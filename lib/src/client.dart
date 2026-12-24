import 'dart:async';
import 'dart:math';

import 'package:flutter/foundation.dart';
import 'package:flutter_webrtc/flutter_webrtc.dart';

import 'platform.dart';
import 'quality.dart';
import 'session.dart';
import 'signaling.dart';

class NetworkQuality {
  const NetworkQuality({
    required this.level,
    required this.sendKbps,
    required this.recvLossPct,
    required this.relayed,
    this.availableKbps,
    this.rttMs,
    this.lossPct,
  });

  final QualityLevelName level;

  /// Video bitrate sent (kbit/s).
  final int sendKbps;

  /// Estimated available uplink bitrate (kbit/s), if known.
  final int? availableKbps;
  final int? rttMs;

  /// Loss seen by the receiver of our stream (%).
  final double? lossPct;

  /// Loss on the stream we receive (%).
  final double recvLossPct;

  /// True if media goes through the TURN relay.
  final bool relayed;
}

class FomaRtcConfig {
  const FomaRtcConfig({
    required this.signalingUrl,
    required this.roomId,
    required this.participantId,
    this.token,
    this.iceServers = const [
      {'urls': 'stun:stun.l.google.com:19302'},
    ],
    this.refreshSession,
    this.media = MediaProfile.audioVideo,
    this.networkProfile = NetworkProfile.auto,
    this.maxVideoBitrateKbps = 600,
    this.onLocalStream,
    this.onRemoteStream,
    this.onStateChange,
    this.onNetworkQuality,
    this.onRemoteVideoPaused,
    this.onPeerLeft,
    this.onError,
  });

  /// Phoenix WebSocket URL, e.g. wss://rtc.example.com/socket/websocket
  final String signalingUrl;
  final String roomId;
  final String participantId;

  /// `signaling_token` returned by the API.
  final String? token;

  /// `ice_servers` returned by the API, including the TURN relay.
  final List<Map<String, dynamic>> iceServers;

  /// Called before each reconnection to get a fresh token and fresh TURN credentials.
  final Future<JoinRoomSession> Function()? refreshSession;

  /// Media to capture: `media` from the API response.
  final MediaProfile media;
  final NetworkProfile networkProfile;

  /// Maximum video bitrate at good quality (kbit/s).
  final int maxVideoBitrateKbps;
  final void Function(MediaStream stream)? onLocalStream;
  final void Function(MediaStream stream)? onRemoteStream;
  final void Function(CallState state)? onStateChange;
  final void Function(NetworkQuality quality)? onNetworkQuality;

  /// The other participant paused (true) or resumed (false) their video because of the network.
  final void Function(bool paused)? onRemoteVideoPaused;
  final void Function(String participantId)? onPeerLeft;
  final void Function(FomaRtcException error)? onError;
}

/// Delay before restarting ICE when the media connection is down.
const _iceDisconnectGrace = Duration(seconds: 3);
const _iceRestartMax = 6;

/// How long the call is kept when the peer loses signaling without hanging up.
const _peerLeftGrace = Duration(seconds: 20);
const _statsInterval = Duration(seconds: 2);

/// After a (re)connection, time given to the peer to say whether it is continuing the call.
const _peerDecision = Duration(seconds: 5);

const _connected = RTCPeerConnectionState.RTCPeerConnectionStateConnected;
const _haveLocalOffer = RTCSignalingState.RTCSignalingStateHaveLocalOffer;

/// ICE identifier of a description: it changes on every ICE restart.
String? _iceUfrag(String sdp) => RegExp(r'^a=ice-ufrag:(\S+)', multiLine: true).firstMatch(sdp)?[1];

double? _number(Object? value) => value is num ? value.toDouble() : double.tryParse('$value');

/// Direct one-to-one call (P2P, relayed by TURN if needed), built for unstable mobile
/// networks: signaling reconnection, ICE restart after a drop or a network change,
/// and video adapted to the available bitrate (down to audio only).
class FomaRtcClient {
  FomaRtcClient(this.config, {@visibleForTesting RtcPlatform platform = const RtcPlatform()})
      : _platform = platform,
        _iceServers = config.iceServers,
        _levels = buildLevels(config.maxVideoBitrateKbps),
        _profile = config.networkProfile,
        _quality = QualityState(level: config.networkProfile == NetworkProfile.low ? 2 : 0) {
    _signaling = Signaling(
      platform: platform,
      url: config.signalingUrl,
      roomId: config.roomId,
      participantId: config.participantId,
      token: config.token,
      refresh: _refresh,
      onJoined: () => _enqueue(_onJoined),
      onLost: () {
        // If media still flows (P2P), the call goes on: only signaling comes back.
        if (!_mediaConnected) _setState(CallState.reconnecting);
      },
      onClosed: (reason) {
        if (_stopped) return;
        _report(reason);
        hangup();
      },
      onEvent: (event, payload) => _enqueue(() => _handle(event, payload)),
    );
  }

  final FomaRtcConfig config;
  final RtcPlatform _platform;
  final List<QualityLevel> _levels;
  late final Signaling _signaling;
  List<Map<String, dynamic>> _iceServers;
  NetworkProfile _profile;
  QualityState _quality;
  CallState _state = CallState.disconnected;
  bool _stopped = true;
  StreamSubscription<void>? _network;
  MediaStream? _localStream;

  RTCPeerConnection? _pc;
  String? _remotePeerId;

  /// Identifier of OUR media connection (changes with every new connection).
  String? _pcId;

  /// Identifier of the peer's one, to tell a renegotiation from a new call.
  String? _remotePcId;

  /// Call we have forgotten (app restarted): its restarts are ignored.
  String? _forgottenPcId;

  /// Remote description applied, and its ICE identifier.
  bool _remoteSet = false;
  String? _remoteUfrag;

  /// True if the call state has been agreed with the peer since our last connection.
  bool _peerReady = false;

  /// Participant who arrived during a call: called as soon as that call ends.
  String? _waitingPeer;

  /// True if we created the initial offer: we are the one who restarts ICE.
  bool _isOfferer = false;
  var _pendingCandidates = <RTCIceCandidate>[];
  int _iceRestarts = 0;
  bool _restartPending = false;
  Timer? _decision;
  Timer? _iceTimer;
  Timer? _peerLeftTimer;
  Timer? _statsTimer;

  final _clock = Stopwatch()..start();
  double _lastBytesSent = 0;
  int? _lastStatsAt;
  ({double lost, double received}) _lastRecv = (lost: 0, received: 0);

  /// Messages are handled one at a time, in order of arrival.
  Future<void> _inbox = Future.value();

  CallState get state => _state;
  bool get _mediaConnected => _pc?.connectionState == _connected;
  int get _minLevel => _profile == NetworkProfile.low ? 1 : 0;

  /// Asks for microphone and camera, then joins the room. A client is used for a single call.
  Future<void> start() async {
    _stopped = false;
    _setState(CallState.connecting);
    try {
      final stream = await _platform.getUserMedia(captureConstraints(
        audio: config.media.audio,
        video: config.media.video,
        low: _profile == NetworkProfile.low,
      ));
      // Hung up during the permission prompt: do not leave the camera on.
      if (_stopped) return await disposeStream(stream);
      _localStream = stream;
      config.onLocalStream?.call(stream);
      _network = _platform.networkChanges.listen((_) => _networkChanged(), onError: (_) {});
      await _signaling.connect();
    } catch (_) {
      hangup();
      rethrow;
    }
  }

  void hangup() {
    if (_stopped) return;
    _stopped = true;
    unawaited(_network?.cancel());
    _decision?.cancel();
    _waitingPeer = null;
    _signaling.close();
    _closeConnection();
    final stream = _localStream;
    _localStream = null;
    if (stream != null) unawaited(disposeStream(stream));
    _setState(CallState.disconnected);
  }

  /// Changes the profile during a call (e.g. a "Data saver" button).
  void setNetworkProfile(NetworkProfile profile) {
    _profile = profile;
    final previous = _quality.level;
    final level = switch (profile) {
      NetworkProfile.low => max(previous, 1),
      NetworkProfile.high => 0,
      NetworkProfile.auto => previous,
    };
    _quality = _quality.copyWith(level: level, badCount: 0, goodCount: 0);
    if (level != previous) unawaited(_applyLevel(previous));
  }

  /// Manually restarts the media route search.
  void restartIce() => _enqueue(_triggerIceRestart);

  // -------------------------------------------------------------------------
  // Signaling
  // -------------------------------------------------------------------------

  void _enqueue(FutureOr<void> Function() task) {
    _inbox = _inbox.then((_) async {
      if (_stopped) return;
      try {
        await task();
      } catch (e) {
        if (!_stopped) _report('client_error', '$e');
      }
    });
  }

  Future<String?> _refresh() async {
    final fresh = await config.refreshSession?.call();
    if (fresh == null) return null;
    if (fresh.iceServers.isNotEmpty) {
      _iceServers = fresh.iceServers;
      try {
        await _pc?.setConfiguration({'iceServers': _iceServers, 'sdpSemantics': 'unified-plan'});
      } catch (_) {
        // The old servers stay in place for this connection.
      }
    }
    return fresh.signalingToken;
  }

  /// Network back, or Wi-Fi ↔ cellular switch: the WebSocket is bound to the old
  /// interface. Reopen it first, then restart ICE.
  void _networkChanged() {
    if (_pc != null) _restartPending = true;
    _signaling.reconnect(immediately: true);
  }

  Future<void> _onJoined() async {
    _signaling.healthy();
    _peerReady = false;
    _decision?.cancel();
    _decision = Timer(_peerDecision, () {});
    _setState(_mediaConnected ? CallState.connected : CallState.connecting);
    // Restart requested during the outage, or media still down.
    if (_restartPending || (_pc != null && !_mediaConnected)) await _triggerIceRestart();
  }

  void _signal(String type, String? target, {String? pcId}) =>
      _signaling.send('signal', {'type': type, 'target_id': target, if (pcId != null) 'pc_id': pcId});

  /// A third participant waits until a working call ends.
  bool _keepWaiting(String peer) {
    if (_remotePeerId == null || peer == _remotePeerId || !_mediaConnected) return false;
    _waitingPeer ??= peer;
    _signal('busy', peer);
    return true;
  }

  Future<void> _handle(String event, Payload payload) async {
    final sender = payload['sender_id'] as String?;
    // A relayed message proves the peer is still in the room.
    if (sender != null && sender == _remotePeerId) _clearPeerLeft();

    switch (event) {
      case 'sfu_error':
        return _report(payload['reason'] as String, payload['detail'] as String?);
      case 'peer_joined':
        return _peerJoined(payload['participant_id'] as String);
      case 'peer_left':
        return _peerLeft(payload['participant_id'] as String, payload['reason'] as String?);
    }

    // Another recipient, or ourselves.
    final target = payload['target_id'];
    if (sender == null || sender == config.participantId) return;
    if (target != null && target != config.participantId) return;
    switch (event) {
      case 'offer':
        await _offerReceived(sender, payload['sdp'] as String, payload['pc_id'] as String?);
      case 'answer':
        await _answerReceived(sender, payload['sdp'] as String, payload['pc_id'] as String?);
      case 'ice_candidate':
        if (payload['candidate'] case final Map<String, dynamic> c
            when _remotePeerId == null || sender == _remotePeerId) {
          final candidate = RTCIceCandidate(
            c['candidate'] as String?,
            c['sdpMid'] as String?,
            c['sdpMLineIndex'] as int?,
          );
          // Candidates may arrive before the remote description.
          _remoteSet ? await _addCandidate(candidate) : _pendingCandidates.add(candidate);
        }
      case 'signal':
        await _signalReceived(sender, payload['type'] as String?, payload['pc_id'] as String?);
    }
  }

  Future<void> _peerJoined(String peer) async {
    if (peer == config.participantId || _keepWaiting(peer)) return;
    // The one who stayed decides, the one who returns waits: offers never cross.
    if (peer == _remotePeerId && _mediaConnected) {
      _clearPeerLeft();
      _peerReady = true;
      _signal('resume', peer, pcId: _pcId);
      // No restart planned: the peer may have missed our offer during its outage.
      return _restartPending ? _triggerIceRestart() : _resendPendingOffer();
    }
    // The participant already present calls the newcomer.
    await _callPeer(peer);
  }

  Future<void> _offerReceived(String peer, String sdp, String? theirPcId) async {
    if (_keepWaiting(peer)) return;
    if (theirPcId != null && theirPcId == _forgottenPcId) return;
    final offering = await _pc?.getSignalingState() == _haveLocalOffer;
    // Both arrived at once and called each other: only one side yields. An offer from before
    // our reconnection (_peerReady false) always yields.
    if (peer == _remotePeerId &&
        _peerReady &&
        _remotePcId == null &&
        offering &&
        config.participantId.compareTo(peer) > 0) {
      return;
    }
    final sameCall = _pc != null && peer == _remotePeerId && theirPcId != null && theirPcId == _remotePcId;
    if (!sameCall) {
      _resetConnection(peer);
      _isOfferer = false;
      if (!await _createConnection()) return;
    } else if (offering) {
      // Offer collision: yield and accept the peer's offer.
      await _pc!.setLocalDescription(RTCSessionDescription('', 'rollback'));
    }
    final pc = _pc;
    if (pc == null) return;
    _remotePcId = theirPcId;
    _peerReady = true;
    await _setRemote(pc, sdp, 'offer');
    final answer = await pc.createAnswer(noConstraints);
    final tuned = _tune(answer.sdp!);
    await pc.setLocalDescription(RTCSessionDescription(tuned, 'answer'));
    if (_pc != pc) return;
    _signaling.send('answer', {'sdp': tuned, 'target_id': peer, 'pc_id': _pcId});
    await _applyLevel();
  }

  Future<void> _answerReceived(String peer, String sdp, String? theirPcId) async {
    final pc = _pc;
    if (pc == null || peer != _remotePeerId || await pc.getSignalingState() != _haveLocalOffer) return;
    // Duplicate (answer to a resent offer): a real answer to our ICE restart carries
    // new identifiers. Applying it would break the restart in progress.
    if (_remoteSet && _iceUfrag(sdp) == _remoteUfrag) return;
    _remotePcId = theirPcId ?? _remotePcId;
    await _setRemote(pc, sdp, 'answer');
    await _applyLevel();
    if (_restartPending) await _triggerIceRestart();
  }

  Future<void> _signalReceived(String peer, String? type, String? theirPcId) async {
    if (type == 'busy') {
      if (peer != _remotePeerId) return;
      // If an answer was already received, a call had taken place: the app must know.
      return _remotePcId != null ? _endCallWith(peer) : _closeConnection();
    }
    if (_remotePeerId == null && (type == 'resume' || type == 'ice_restart_request')) {
      // App restarted: the peer is continuing a call we have forgotten.
      _forgottenPcId = theirPcId;
      return _callPeer(peer);
    }
    if (peer != _remotePeerId) return;
    _peerReady = true;
    switch (type) {
      case 'resume':
        // Without _remotePcId, our own call is already on its way.
        if (_remotePcId != null && (_restartPending || !_mediaConnected)) await _triggerIceRestart();
      case 'ice_restart_request':
        if (_isOfferer) {
          await _triggerIceRestart(fromPeer: true);
        } else if (!_mediaConnected && config.participantId.compareTo(peer) > 0) {
          // Neither side believes it made the offer: only one of them restarts the call.
          await _callPeer(peer);
        }
      case 'video_paused':
        config.onRemoteVideoPaused?.call(true);
      case 'video_resumed':
        config.onRemoteVideoPaused?.call(false);
    }
  }

  void _peerLeft(String peer, String? reason) {
    if (peer == _waitingPeer) _waitingPeer = null;
    if (peer != _remotePeerId) return;
    final media = _pc?.connectionState;
    if (reason == 'hangup' ||
        _pc == null ||
        media == RTCPeerConnectionState.RTCPeerConnectionStateDisconnected ||
        media == RTCPeerConnectionState.RTCPeerConnectionStateFailed) {
      return _endCallWith(peer);
    }
    // Media may still flow. If the call is being set up, this is the late notice that the
    // peer's previous connection ended: dropping the call here would leave both sides stuck.
    _clearPeerLeft();
    _peerLeftTimer = Timer(_peerLeftGrace, () {
      _peerLeftTimer = null;
      if (!_mediaConnected) _endCallWith(peer);
    });
  }

  void _endCallWith(String peer) {
    _closeConnection();
    if (_signaling.joined) _setState(CallState.connecting);
    final next = _waitingPeer;
    _waitingPeer = null;
    config.onPeerLeft?.call(peer);
    if (next != null) {
      _enqueue(() async {
        if (_remotePeerId == null) await _callPeer(next);
      });
    }
  }

  void _clearPeerLeft() {
    _peerLeftTimer?.cancel();
    _peerLeftTimer = null;
  }

  // -------------------------------------------------------------------------
  // Media connection, ICE restart
  // -------------------------------------------------------------------------

  /// Starts a new call, dropping any previous connection.
  Future<void> _callPeer(String peer) async {
    _resetConnection(peer);
    _isOfferer = true;
    _peerReady = true;
    if (await _createConnection()) await _sendOffer();
  }

  Future<void> _sendOffer() async {
    final pc = _pc;
    if (pc == null) return;
    final sdp = _tune((await pc.createOffer(noConstraints)).sdp!);
    await pc.setLocalDescription(RTCSessionDescription(sdp, 'offer'));
    if (_pc == pc) _signaling.send('offer', {'sdp': sdp, 'target_id': _remotePeerId, 'pc_id': _pcId});
  }

  /// Restarts the media route search without dropping the call. Only the author of the
  /// initial offer restarts; the other side asks for it.
  Future<void> _triggerIceRestart({bool fromPeer = false}) async {
    final pc = _pc;
    if (pc == null || _remotePeerId == null) return;
    if (!_signaling.joined) {
      _restartPending = true;
      return;
    }
    if (!_peerReady && (_decision?.isActive ?? false)) {
      // The peer will say whether it is continuing the call; if it stays silent, restart anyway.
      _restartPending = true;
      return _scheduleIceRestart(_peerDecision);
    }
    // Only restarts made while media is down count as failures.
    if (!_mediaConnected) {
      if (_iceRestarts >= _iceRestartMax) return _report('media_unreachable', 'check the network and the TURN relay');
      _iceRestarts += 1;
      _setState(CallState.reconnecting);
    }
    if (!_isOfferer) {
      _restartPending = false;
      return _signal('ice_restart_request', _remotePeerId);
    }
    if (await pc.getSignalingState() != RTCSignalingState.RTCSignalingStateStable) {
      // Unanswered offer: resend it, and restart with up-to-date addresses as soon as
      // the answer arrives.
      if (!fromPeer) _restartPending = true;
      return _resendPendingOffer();
    }
    if (_pc != pc) return;
    _restartPending = false;
    await pc.restartIce();
    await _sendOffer();
  }

  Future<void> _resendPendingOffer() async {
    final pc = _pc;
    if (!_isOfferer || pc == null || await pc.getSignalingState() != _haveLocalOffer) return;
    final sdp = (await pc.getLocalDescription())?.sdp;
    if (sdp == null || _pc != pc) return;
    _signaling.send('offer', {'sdp': sdp, 'target_id': _remotePeerId, 'pc_id': _pcId});
  }

  void _scheduleIceRestart(Duration delay) {
    _iceTimer?.cancel();
    _iceTimer = Timer(delay, () {
      final state = _pc?.iceConnectionState;
      if (state == RTCIceConnectionState.RTCIceConnectionStateDisconnected ||
          state == RTCIceConnectionState.RTCIceConnectionStateFailed) {
        _enqueue(_triggerIceRestart);
      }
    });
  }

  /// Loss repair always on; nearly free silences except in the `high` profile.
  String _tune(String sdp) => tuneOpusSdp(sdp, dtx: _profile != NetworkProfile.high);

  Future<void> _setRemote(RTCPeerConnection pc, String sdp, String type) async {
    await pc.setRemoteDescription(RTCSessionDescription(sdp, type));
    if (_pc != pc) return;
    _remoteSet = true;
    _remoteUfrag = _iceUfrag(sdp);
    final queued = _pendingCandidates;
    _pendingCandidates = [];
    for (final candidate in queued) {
      await _addCandidate(candidate);
    }
  }

  Future<void> _addCandidate(RTCIceCandidate candidate) async {
    try {
      await _pc?.addCandidate(candidate);
    } catch (e) {
      debugPrint('[FomaRTC] ICE candidate rejected: $e');
    }
  }

  void _resetConnection(String peer) {
    // Candidates from the new peer may have arrived before its offer.
    final early = _remotePeerId == null || _remotePeerId == peer ? _pendingCandidates : <RTCIceCandidate>[];
    _closeConnection();
    _pendingCandidates = early;
    _remotePeerId = peer;
    if (_waitingPeer == peer) _waitingPeer = null;
  }

  void _closeConnection() {
    _statsTimer?.cancel();
    _statsTimer = null;
    _iceTimer?.cancel();
    _clearPeerLeft();
    final pc = _pc;
    _pc = null;
    _pcId = null;
    _remotePeerId = null;
    _remotePcId = null;
    _remoteSet = false;
    _remoteUfrag = null;
    _pendingCandidates = [];
    _iceRestarts = 0;
    _restartPending = false;
    if (pc != null) unawaited(disposeConnection(pc));
  }

  /// Returns `false` if the call was dropped during creation.
  Future<bool> _createConnection() async {
    final peer = _remotePeerId;
    final pc = await _platform.createPeerConnection(_iceServers);
    final stream = _localStream;
    if (_stopped || stream == null || _remotePeerId != peer) {
      unawaited(disposeConnection(pc));
      return false;
    }
    _pc = pc;
    _pcId = Random().nextInt(1 << 32).toRadixString(36);

    pc.onIceCandidate = (candidate) {
      if (_pc != pc || (candidate.candidate ?? '').isEmpty) return;
      _signaling.send('ice_candidate', {'candidate': candidate.toMap(), 'target_id': _remotePeerId});
    };
    pc.onTrack = (event) {
      if (_pc == pc && event.streams.isNotEmpty) config.onRemoteStream?.call(event.streams.first);
    };
    pc.onIceConnectionState = (state) {
      if (_pc != pc) return;
      switch (state) {
        case RTCIceConnectionState.RTCIceConnectionStateConnected:
        case RTCIceConnectionState.RTCIceConnectionStateCompleted:
          _iceTimer?.cancel();
          _iceRestarts = 0;
        case RTCIceConnectionState.RTCIceConnectionStateDisconnected:
          // Often brief on mobile: allow some time before restarting.
          _scheduleIceRestart(_iceDisconnectGrace);
        case RTCIceConnectionState.RTCIceConnectionStateFailed:
          _scheduleIceRestart(Duration.zero);
        default:
      }
    };
    pc.onConnectionState = (state) {
      if (_pc != pc) return;
      if (state == _connected) {
        _setState(CallState.connected);
        _startStats();
      } else if (state == RTCPeerConnectionState.RTCPeerConnectionStateDisconnected ||
          state == RTCPeerConnectionState.RTCPeerConnectionStateFailed) {
        _setState(CallState.reconnecting);
        // Peer gone from the server AND from media, and someone is waiting: no point in holding on.
        if (_waitingPeer != null && _peerLeftTimer != null) _endCallWith(_remotePeerId!);
      }
    };
    for (final track in stream.getTracks()) {
      await pc.addTrack(track, stream);
    }
    return _pc == pc;
  }

  // -------------------------------------------------------------------------
  // Adaptive quality
  // -------------------------------------------------------------------------

  /// Applies the current level to the video sent (bitrate, resolution, pause).
  Future<void> _applyLevel([int? previous]) async {
    final level = _levels[_quality.level];
    try {
      final senders = await _pc?.getSenders() ?? const <RTCRtpSender>[];
      for (final sender in senders.where((s) => s.track?.kind == 'video')) {
        final params = sender.parameters;
        for (final encoding in params.encodings ?? const <RTCRtpEncoding>[]) {
          encoding.active = level.videoActive;
          if (level.videoActive) {
            encoding.maxBitrate = level.maxKbps * 1000;
            encoding.scaleResolutionDownBy = level.scaleDown;
          }
        }
        // On a weak network, keep motion smooth and give up sharpness.
        params.degradationPreference = RTCDegradationPreference.MAINTAIN_FRAMERATE;
        await sender.setParameters(params);
      }
    } catch (e) {
      debugPrint('[FomaRTC] Video settings rejected: $e');
      return;
    }
    if (previous == null || _remotePeerId == null) return;
    if (_levels[previous].videoActive != level.videoActive) {
      _signal(level.videoActive ? 'video_resumed' : 'video_paused', _remotePeerId);
    }
  }

  void _startStats() {
    if (_statsTimer != null) return;
    _lastBytesSent = 0;
    _lastStatsAt = null;
    _lastRecv = (lost: 0, received: 0);
    _statsTimer = Timer.periodic(_statsInterval, (_) async {
      try {
        await _sampleStats();
      } catch (e) {
        debugPrint('[FomaRTC] Statistics unavailable: $e');
      }
    });
  }

  Future<void> _sampleStats() async {
    final pc = _pc;
    if (pc == null || !_mediaConnected) return;
    final reports = {for (final report in await pc.getStats()) report.id: report};
    if (_pc != pc) return;

    StatsReport? pair;
    for (final r in reports.values) {
      if (r.type == 'transport') pair = reports[r.values['selectedCandidatePairId']] ?? pair;
    }
    double? loss, rtt;
    var bytesSent = 0.0, lost = 0.0, received = 0.0;
    for (final r in reports.values) {
      final v = r.values;
      switch (r.type) {
        case 'candidate-pair' when pair == null && '${v['nominated']}' == 'true' && v['state'] == 'succeeded':
          pair = r;
        case 'outbound-rtp' when v['kind'] == 'video':
          bytesSent += _number(v['bytesSent']) ?? 0;
        // Video is the most representative; audio is used when video is paused.
        case 'remote-inbound-rtp' when v['kind'] == 'video' || loss == null:
          loss = _number(v['fractionLost']);
          rtt = _number(v['roundTripTime']);
        case 'inbound-rtp':
          lost += _number(v['packetsLost']) ?? 0;
          received += _number(v['packetsReceived']) ?? 0;
      }
    }

    final now = _clock.elapsedMilliseconds;
    final last = _lastStatsAt;
    final sendBps = last == null || now <= last ? null : max(0.0, (bytesSent - _lastBytesSent) * 8000 / (now - last));
    _lastBytesSent = bytesSent;
    _lastStatsAt = now;
    final newLost = max(0.0, lost - _lastRecv.lost);
    final newPackets = newLost + max(0.0, received - _lastRecv.received);
    _lastRecv = (lost: lost, received: received);

    rtt ??= _number(pair?.values['currentRoundTripTime']);
    final available = _number(pair?.values['availableOutgoingBitrate']);
    if (_profile != NetworkProfile.high) {
      final before = _quality.level;
      _quality = nextQuality(
        _quality,
        QualitySample(
          now: now,
          availableOutgoingBps: available,
          sendBps: sendBps,
          lossFraction: loss,
          rttSeconds: rtt,
        ),
        _levels,
        _minLevel,
      );
      if (_quality.level != before) await _applyLevel(before);
      if (_stopped) return;
    }

    config.onNetworkQuality?.call(NetworkQuality(
      level: _levels[_quality.level].name,
      sendKbps: ((sendBps ?? 0) / 1000).round(),
      availableKbps: available == null ? null : (available / 1000).round(),
      rttMs: rtt == null ? null : (rtt * 1000).round(),
      lossPct: loss == null ? null : (loss * 1000).round() / 10,
      recvLossPct: newPackets > 0 ? (1000 * newLost / newPackets).round() / 10 : 0,
      relayed: reports[pair?.values['localCandidateId']]?.values['candidateType'] == 'relay',
    ));
  }

  void _report(String reason, [String? detail]) => config.onError?.call(FomaRtcException(reason, detail));

  void _setState(CallState state) {
    if (_state == state) return;
    _state = state;
    config.onStateChange?.call(state);
  }
}
