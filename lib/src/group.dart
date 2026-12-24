import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:flutter/foundation.dart';
import 'package:flutter_webrtc/flutter_webrtc.dart';

import 'platform.dart';
import 'quality.dart';
import 'session.dart';
import 'signaling.dart';

enum TrackSource {
  microphone('microphone'),
  camera('camera'),
  screen('screen'),
  screenAudio('screen_audio');

  const TrackSource(this.wire);

  /// Name used by the server.
  final String wire;
}

/// Received quality. [paused]: video off because of the network, audio kept.
enum TrackQuality { paused, low, medium, high }

/// Maximum quality wanted. [off]: stop receiving the video.
enum WantedQuality { off, low, medium, high }

class RemoteTrack {
  RemoteTrack._(this.id, this.participantId, this.source, this._muted, this.stream, this.track);

  final String id;
  final String participantId;
  final TrackSource source;

  /// Display it with `renderer.setSrcObject(stream: stream, trackId: track.id)`.
  final MediaStream stream;
  final MediaStreamTrack track;
  bool _muted;

  bool get muted => _muted;
  bool get isVideo => track.kind == 'video';
}

class GroupMessage {
  const GroupMessage(this.from, this.topic, this.data);

  final String from;
  final String topic;
  final Object? data;
}

class GroupConfig {
  const GroupConfig({
    required this.signalingUrl,
    required this.roomId,
    required this.participantId,
    required this.token,
    this.iceServers = const [],
    this.refreshSession,
    this.media = MediaProfile.audioVideo,
    this.publish = true,
    this.networkProfile = NetworkProfile.auto,
    this.maxVideoBitrateKbps = 600,
    this.onLocalStream,
    this.onStateChange,
    this.onParticipantJoined,
    this.onParticipantLeft,
    this.onTrackAdded,
    this.onTrackRemoved,
    this.onTrackMuted,
    this.onTrackQuality,
    this.onActiveSpeakers,
    this.onMessage,
    this.onScreenShareStopped,
    this.onError,
  });

  /// Phoenix WebSocket URL, e.g. wss://rtc.example.com/socket/websocket
  final String signalingUrl;
  final String roomId;
  final String participantId;

  /// `signaling_token` returned by the API. It also names the media server.
  final String token;
  final List<Map<String, dynamic>> iceServers;

  /// Called before each reconnection to get a fresh token and fresh TURN credentials.
  final Future<JoinRoomSession> Function()? refreshSession;

  /// Media to capture: `media` from the API response.
  final MediaProfile media;

  /// `false`: attend the call without microphone or camera.
  final bool publish;

  /// `low`: a single 320×240 video at 15 fps.
  final NetworkProfile networkProfile;

  /// Maximum camera bitrate (kbit/s).
  final int maxVideoBitrateKbps;
  final void Function(MediaStream stream)? onLocalStream;
  final void Function(CallState state)? onStateChange;
  final void Function(String participantId)? onParticipantJoined;
  final void Function(String participantId)? onParticipantLeft;
  final void Function(RemoteTrack track)? onTrackAdded;
  final void Function(RemoteTrack track)? onTrackRemoved;
  final void Function(RemoteTrack track)? onTrackMuted;

  /// The server changed the received quality, based on the network.
  final void Function(RemoteTrack track, TrackQuality quality)? onTrackQuality;
  final void Function(List<String> participantIds)? onActiveSpeakers;
  final void Function(GroupMessage message)? onMessage;
  final void Function()? onScreenShareStopped;
  final void Function(FomaRtcException error)? onError;
}

class _LocalTrack {
  _LocalTrack(this.track, this.stream);

  final MediaStreamTrack track;
  final MediaStream stream;
}

/// One sending line of the `publisher` connection.
class _Sent {
  _Sent(this.sender, this.track);

  final RTCRtpSender sender;
  MediaStreamTrack? track;
  String? mid;
}

/// One connection to the SFU; fully replaced after an outage.
class _Session {
  _Session(this.publisher, this.subscriber);

  final RTCPeerConnection publisher;
  final RTCPeerConnection subscriber;
  late final RTCDataChannel channel;

  /// In creation order, which is also the order of the lines in the offer.
  final sent = <TrackSource, _Sent>{};

  /// Received tracks, by `mid`.
  final lines = <String, RTCTrackEvent>{};
  List<Payload> infos = const [];

  /// Number of the last offer sent.
  int offers = 0;

  /// Offer sent, answer pending.
  bool offering = false;

  /// A track was added since the last offer.
  bool dirty = true;
  final timers = <Timer>{};
}

const _answerTimeout = Duration(seconds: 15);
const _mediaTimeout = Duration(seconds: 20);
const _disconnectGrace = Duration(seconds: 5);
const _presenceDelay = Duration(seconds: 5);
const _maxMessageBytes = 16 * 1024;

/// Session lost on the server side: a new connection restores it.
const _retry = {'sfu_unavailable', 'timeout', 'internal_error', 'not_joined'};

/// Retrying would change nothing: the app decides.
const _fatal = {'room_full', 'sfu_full', 'wrong_mode'};

const _connected = RTCPeerConnectionState.RTCPeerConnectionStateConnected;

/// Group call through the SFU: microphone, camera, screen sharing and messages.
///
/// Every outage (network, media server, signaling) follows the same path: new token,
/// new connection, then local tracks are published again.
class FomaRtcGroupClient {
  FomaRtcGroupClient(this.config, {@visibleForTesting RtcPlatform platform = const RtcPlatform()})
      : _platform = platform,
        _iceServers = config.iceServers {
    _signaling = Signaling(
      platform: platform,
      url: config.signalingUrl,
      roomId: config.roomId,
      participantId: config.participantId,
      token: config.token,
      refresh: () async {
        final fresh = await config.refreshSession?.call();
        if (fresh != null && fresh.iceServers.isNotEmpty) _iceServers = fresh.iceServers;
        return fresh?.signalingToken;
      },
      onJoined: () {
        _checkPresence();
        _signaling.send('sfu_join', {});
      },
      onLost: () {
        _losses += 1;
        _closeSession();
        _setState(CallState.reconnecting);
      },
      onClosed: _fail,
      onEvent: (event, payload) => unawaited(_enqueue(() => _handle(event, payload))),
    );
  }

  final GroupConfig config;
  final RtcPlatform _platform;
  late final Signaling _signaling;
  List<Map<String, dynamic>> _iceServers;
  _Session? _session;

  /// Changes every time a session opens or closes.
  int _generation = 0;

  /// Number of outages: an error caused by an already known outage does not count.
  int _losses = 0;
  final _local = <TrackSource, _LocalTrack>{};
  final _muted = <TrackSource>{};
  final _remote = <String, RemoteTrack>{};
  final _participants = <String>{};

  /// Present before an outage, not seen again yet.
  var _unconfirmed = <String>{};
  CallState _state = CallState.disconnected;
  bool _stopped = true;
  StreamSubscription<void>? _network;
  Timer? _presence;

  /// Messages are handled one at a time, in order of arrival.
  Future<void> _inbox = Future.value();

  CallState get state => _state;
  Iterable<RemoteTrack> get tracks => _remote.values;
  Iterable<String> get participants => _participants;

  /// Asks for microphone and camera, then joins the room. A client is used for a single call.
  Future<void> start() async {
    _stopped = false;
    _setState(CallState.connecting);
    try {
      if (config.publish) await _capture();
      if (_stopped) return;
      _network = _platform.networkChanges.listen(
        (_) => _signaling.reconnect(immediately: true),
        onError: (_) {},
      );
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
    _presence?.cancel();
    _signaling.close();
    _closeSession();
    for (final stream in {for (final local in _local.values) local.stream}) {
      unawaited(disposeStream(stream));
    }
    _local.clear();
    _participants.clear();
    _setState(CallState.disconnected);
  }

  /// Mutes or unmutes a local track; the others are notified.
  void setMuted(TrackSource source, bool muted) {
    muted ? _muted.add(source) : _muted.remove(source);
    final local = _local[source];
    if (local == null) return;
    local.track.enabled = !muted;
    _sendTrackState(source, muted ? 'muted' : 'active');
  }

  /// Fails if the user declines. See the README for Android and iOS.
  Future<MediaStream> startScreenShare({Map<String, dynamic>? constraints}) async {
    final stream = await _platform.getDisplayMedia(constraints ??
        {
          'video': {
            'frameRate': {'ideal': 15, 'max': 30},
          },
          'audio': config.media.audio,
        });
    if (_stopped) {
      await disposeStream(stream);
      throw const FomaRtcException('call_ended');
    }
    _stopSharing();
    _muted.removeAll([TrackSource.screen, TrackSource.screenAudio]);
    final video = stream.getVideoTracks().first;
    video.onEnded = stopScreenShare;
    _local[TrackSource.screen] = _LocalTrack(video, stream);
    for (final audio in stream.getAudioTracks().take(1)) {
      _local[TrackSource.screenAudio] = _LocalTrack(audio, stream);
    }
    await _enqueue(_publishLocal);
    return stream;
  }

  void stopScreenShare() {
    if (_stopSharing()) config.onScreenShareStopped?.call();
  }

  /// E.g. `low` for a thumbnail, `off` for a hidden video.
  void setTrackQuality(String trackId, WantedQuality quality) =>
      _signaling.send('sfu_subscribe', {'track_id': trackId, 'quality': quality.name});

  /// Sends a message to everyone, or to [to]. Returns `false` if the connection is not ready.
  /// Server limits: 16 KiB per message, 50 messages per second.
  bool sendMessage(String topic, Object? data, {String? to}) {
    final text = jsonEncode({'topic': topic, 'data': data, if (to != null) 'to': to});
    if (utf8.encode(text).length > _maxMessageBytes) {
      throw const FomaRtcException('message_too_large', '16 KiB at most');
    }
    final channel = _session?.channel;
    if (channel?.state != RTCDataChannelState.RTCDataChannelOpen) return false;
    channel!.send(RTCDataChannelMessage(text)).ignore();
    return true;
  }

  // -------------------------------------------------------------------------
  // Server messages
  // -------------------------------------------------------------------------

  Future<void> _enqueue(FutureOr<void> Function() task) => _inbox = _inbox.then((_) async {
        if (_stopped) return;
        final losses = _losses;
        try {
          await task();
        } catch (e) {
          if (_stopped || losses != _losses) return;
          _report('client_error', '$e');
          // A failed negotiation leaves the session in an unknown state.
          _signaling.reconnect();
        }
      });

  Future<void> _handle(String event, Payload payload) async {
    switch (event) {
      case 'peer_joined':
        // The newcomer does not know yet who is present.
        _signaling.send('peer_announce', {});
        return _seen(payload['participant_id'] as String);
      case 'peer_announce':
        return _seen(payload['participant_id'] as String);
      case 'peer_left':
        return _left(payload['participant_id'] as String);
      case 'sfu_joined':
        await _openSession();
        return _publishLocal();
      case 'sfu_error':
        final reason = payload['reason'] as String;
        if (_fatal.contains(reason)) return _fail(reason);
        _report(reason, payload['detail'] as String?);
        if (_retry.contains(reason)) _signaling.reconnect();
        return;
    }

    final session = _session;
    if (session == null) return;
    switch (event) {
      case 'sfu_answer':
        if (!session.offering) return;
        await session.publisher.setRemoteDescription(RTCSessionDescription(payload['sdp'] as String, 'answer'));
        session.offering = false;
        if (session.dirty) await _negotiate(session);
      case 'sfu_offer':
        final pc = session.subscriber;
        await pc.setRemoteDescription(RTCSessionDescription(payload['sdp'] as String, 'offer'));
        final answer = await pc.createAnswer(noConstraints);
        await pc.setLocalDescription(answer);
        if (_session != session) return;
        _signaling.send('sfu_answer', {'sdp': answer.sdp});
        _updateTracks(session, payload['tracks']);
      case 'sfu_tracks':
        _updateTracks(session, payload['tracks']);
      case 'sfu_speakers':
        config.onActiveSpeakers?.call(List<String>.from(payload['speakers'] as List));
      case 'sfu_quality':
        final track = _remote[payload['track_id']];
        final quality = TrackQuality.values.asNameMap()[payload['quality']];
        if (track != null && quality != null) config.onTrackQuality?.call(track, quality);
    }
  }

  void _seen(String id) {
    _unconfirmed.remove(id);
    if (id != config.participantId && _participants.add(id)) config.onParticipantJoined?.call(id);
  }

  void _left(String id) {
    if (_participants.remove(id)) config.onParticipantLeft?.call(id);
  }

  /// After an outage: those who do not show up again left in the meantime.
  void _checkPresence() {
    _presence?.cancel();
    _unconfirmed = {..._participants};
    _presence = Timer(_presenceDelay, () => _unconfirmed.toList().forEach(_left));
  }

  // -------------------------------------------------------------------------
  // Media connections
  // -------------------------------------------------------------------------

  Future<void> _openSession() async {
    _closeSession();
    final generation = _generation;
    final publisher = await _platform.createPeerConnection(_iceServers);
    final RTCPeerConnection subscriber;
    final RTCDataChannel channel;
    try {
      subscriber = await _platform.createPeerConnection(_iceServers);
      // Present even without microphone or camera, so the sending connection always exists.
      channel = await publisher.createDataChannel('fomartc', RTCDataChannelInit());
    } catch (_) {
      unawaited(disposeConnection(publisher));
      rethrow;
    }
    // Hung up or disconnected during creation.
    if (generation != _generation) {
      unawaited(disposeConnection(publisher));
      unawaited(disposeConnection(subscriber));
      return;
    }
    final session = _Session(publisher, subscriber)..channel = channel;
    _session = session;
    for (final (target, pc) in [('publisher', publisher), ('subscriber', subscriber)]) {
      pc.onIceCandidate = (candidate) {
        if (_session != session || (candidate.candidate ?? '').isEmpty) return;
        _signaling.send('sfu_candidate', {'target': target, 'candidate': candidate.toMap()});
      };
      pc.onConnectionState = (state) => _connectionChanged(session, pc, state);
    }
    subscriber.onTrack = (event) {
      final mid = event.transceiver?.mid ?? '';
      if (_session != session || mid.isEmpty) return;
      session.lines[mid] = event;
      // On mobile, the track may arrive after the list that announces it.
      _refreshTracks(session);
    };
    channel.onMessage = (message) {
      if (_session != session || message.isBinary) return;
      final json = jsonDecode(message.text) as Map<String, dynamic>;
      config.onMessage?.call(GroupMessage(json['from'] as String, json['topic'] as String, json['data']));
    };
    _expect(session, _mediaTimeout, () => publisher.connectionState == _connected);
  }

  void _connectionChanged(_Session session, RTCPeerConnection pc, RTCPeerConnectionState state) {
    if (_session != session) return;
    if (state == RTCPeerConnectionState.RTCPeerConnectionStateFailed) {
      _signaling.reconnect();
    } else if (state == RTCPeerConnectionState.RTCPeerConnectionStateDisconnected) {
      // Often brief on mobile: allow some time before starting over.
      _expect(session, _disconnectGrace, () => pc.connectionState == _connected);
    } else if (pc == session.publisher && state == _connected) {
      _signaling.healthy();
      _setState(CallState.connected);
    }
  }

  /// Restarts the connection if [done] is not true in time.
  void _expect(_Session session, Duration delay, bool Function() done) {
    late final Timer timer;
    timer = Timer(delay, () {
      session.timers.remove(timer);
      if (_session == session && !done()) _signaling.reconnect();
    });
    session.timers.add(timer);
  }

  void _closeSession() {
    _generation += 1;
    final session = _session;
    if (session == null) return;
    _session = null;
    for (final timer in session.timers) {
      timer.cancel();
    }
    // The app first: it must detach its views from the tracks.
    _remote.values.toList().forEach(_removeTrack);
    config.onActiveSpeakers?.call(const []);
    unawaited(disposeConnection(session.publisher));
    unawaited(disposeConnection(session.subscriber));
  }

  /// Aligns the sending connection with the local tracks.
  Future<void> _publishLocal() async {
    final session = _session;
    if (session == null) return;
    for (final source in TrackSource.values) {
      final local = _local[source];
      final sent = session.sent[source];
      if (sent != null) {
        // Line already negotiated (second screen share): only the track changes.
        if (sent.track == local?.track) continue;
        await sent.sender.replaceTrack(local?.track);
        sent.track = local?.track;
        if (local != null) _sendTrackState(source, _muted.contains(source) ? 'muted' : 'active');
      } else if (local != null) {
        final transceiver = await session.publisher.addTransceiver(
          track: local.track,
          init: RTCRtpTransceiverInit(
            direction: TransceiverDirection.SendOnly,
            streams: [local.stream],
            sendEncodings: _encodings(source),
          ),
        );
        session.sent[source] = _Sent(transceiver.sender, local.track);
        session.dirty = true;
        if (source == TrackSource.screen) await _keepSharp(transceiver.sender);
      }
      if (_session != session) return;
    }
    if (session.dirty && !session.offering) await _negotiate(session);
  }

  /// Text must stay readable: a weak network lowers the frame rate instead.
  Future<void> _keepSharp(RTCRtpSender sender) async {
    try {
      await sender.setParameters(
        sender.parameters..degradationPreference = RTCDegradationPreference.MAINTAIN_RESOLUTION,
      );
    } catch (e) {
      debugPrint('[FomaRTC] Screen share settings rejected: $e');
    }
  }

  List<RTCRtpEncoding>? _encodings(TrackSource source) {
    final max = config.maxVideoBitrateKbps * 1000;
    return switch (source) {
      TrackSource.screen => [RTCRtpEncoding(maxBitrate: 1500000)],
      TrackSource.camera when config.networkProfile == NetworkProfile.low => [
          RTCRtpEncoding(maxBitrate: min(max, 200000)),
        ],
      // Two sizes sent: the server picks the right one for each receiver.
      TrackSource.camera => [
          RTCRtpEncoding(rid: 'q', scaleResolutionDownBy: 2, maxBitrate: min(max ~/ 3, 200000)),
          RTCRtpEncoding(rid: 'f', maxBitrate: max),
        ],
      _ => null,
    };
  }

  Future<void> _negotiate(_Session session) async {
    final offerNumber = ++session.offers;
    session.offering = true;
    session.dirty = false;
    final pc = session.publisher;
    final offer = await pc.createOffer(noConstraints);
    final sdp = tuneOpusSdp(offer.sdp!, dtx: config.networkProfile != NetworkProfile.high);
    await pc.setLocalDescription(RTCSessionDescription(sdp, 'offer'));
    // The `mid` only exists after the offer, and the plugin's objects do not update themselves.
    final transceivers = await pc.getTransceivers();
    if (_session != session) return;
    for (final (i, sent) in session.sent.values.indexed) {
      sent.mid = transceivers[i].mid;
    }
    // Before the offer: a muted track must not be heard, not even for a moment.
    session.sent.keys.where(_muted.contains).forEach((source) => _sendTrackState(source, 'muted'));
    _signaling.send('sfu_offer', {
      'sdp': sdp,
      'tracks': [
        for (final MapEntry(key: source, value: sent) in session.sent.entries) {'mid': sent.mid, 'source': source.wire},
      ],
    });
    // Screen share stopped while the offer was being prepared.
    session.sent.keys
        .where((source) => !_local.containsKey(source))
        .forEach((source) => _sendTrackState(source, 'ended'));
    _expect(session, _answerTimeout, () => !session.offering || session.offers != offerNumber);
  }

  void _sendTrackState(TrackSource source, String state) {
    final mid = _session?.sent[source]?.mid;
    if (mid != null) _signaling.send('sfu_track_state', {'mid': mid, 'state': state});
  }

  /// [infos] is the full list of received tracks.
  void _updateTracks(_Session session, Object? infos) {
    session.infos = [for (final info in infos as List) info as Payload];
    _refreshTracks(session);
  }

  void _refreshTracks(_Session session) {
    final wanted = {for (final info in session.infos) info['track_id']: info};
    for (final track in _remote.values.toList()) {
      final info = wanted[track.id];
      if (info == null || session.lines[info['mid']]?.track != track.track) _removeTrack(track);
    }
    for (final info in session.infos) {
      final id = info['track_id'] as String;
      final muted = info['muted'] as bool;
      final known = _remote[id];
      if (known != null) {
        if (known._muted != muted) {
          known._muted = muted;
          config.onTrackMuted?.call(known);
        }
        continue;
      }
      // Line not negotiated yet: the next offer will bring it, with the same list.
      final line = session.lines[info['mid']];
      if (line == null || line.streams.isEmpty) continue;
      final participantId = info['participant_id'] as String;
      _seen(participantId);
      final source = TrackSource.values.firstWhere(
        (s) => s.wire == info['source'],
        orElse: () => info['kind'] == 'audio' ? TrackSource.microphone : TrackSource.camera,
      );
      final added = RemoteTrack._(id, participantId, source, muted, line.streams.first, line.track);
      _remote[id] = added;
      config.onTrackAdded?.call(added);
    }
  }

  void _removeTrack(RemoteTrack track) {
    _remote.remove(track.id);
    config.onTrackRemoved?.call(track);
  }

  // -------------------------------------------------------------------------
  // Capture, end of call
  // -------------------------------------------------------------------------

  Future<void> _capture() async {
    final stream = await _platform.getUserMedia(captureConstraints(
      audio: config.media.audio,
      video: config.media.video,
      low: config.networkProfile == NetworkProfile.low,
    ));
    // Hung up during the permission prompt: do not leave the camera on.
    if (_stopped) return disposeStream(stream);
    for (final track in stream.getTracks()) {
      final source = track.kind == 'audio' ? TrackSource.microphone : TrackSource.camera;
      if (_muted.contains(source)) track.enabled = false;
      _local[source] = _LocalTrack(track, stream);
    }
    config.onLocalStream?.call(stream);
  }

  bool _stopSharing() {
    final stream = _local[TrackSource.screen]?.stream;
    if (stream == null) return false;
    for (final source in [TrackSource.screen, TrackSource.screenAudio]) {
      if (_local.remove(source) != null) _sendTrackState(source, 'ended');
    }
    unawaited(_enqueue(_publishLocal));
    unawaited(disposeStream(stream));
    return true;
  }

  void _fail(String reason) {
    if (_stopped) return;
    _report(reason);
    hangup();
  }

  void _report(String reason, [String? detail]) => config.onError?.call(FomaRtcException(reason, detail));

  void _setState(CallState state) {
    if (_state == state) return;
    _state = state;
    config.onStateChange?.call(state);
  }
}
