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

  /// Débit vidéo envoyé (kbit/s).
  final int sendKbps;

  /// Estimation du débit montant disponible (kbit/s), si connue.
  final int? availableKbps;
  final int? rttMs;

  /// Perte vue par le destinataire de notre flux (%).
  final double? lossPct;

  /// Perte sur le flux que nous recevons (%).
  final double recvLossPct;

  /// Vrai si le média passe par le relais TURN.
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

  /// URL WebSocket Phoenix, ex. wss://rtc.example.com/socket/websocket
  final String signalingUrl;
  final String roomId;
  final String participantId;

  /// `signaling_token` renvoyé par l'API.
  final String? token;

  /// `ice_servers` renvoyés par l'API, avec le relais TURN.
  final List<Map<String, dynamic>> iceServers;

  /// Appelé avant chaque reconnexion pour obtenir un jeton et des identifiants TURN frais.
  final Future<JoinRoomSession> Function()? refreshSession;

  /// Médias à capturer : `media` de la réponse de l'API.
  final MediaProfile media;
  final NetworkProfile networkProfile;

  /// Débit vidéo maximal en bonne qualité (kbit/s).
  final int maxVideoBitrateKbps;
  final void Function(MediaStream stream)? onLocalStream;
  final void Function(MediaStream stream)? onRemoteStream;
  final void Function(CallState state)? onStateChange;
  final void Function(NetworkQuality quality)? onNetworkQuality;

  /// Le correspondant a coupé (true) ou rétabli (false) sa vidéo à cause du réseau.
  final void Function(bool paused)? onRemoteVideoPaused;
  final void Function(String participantId)? onPeerLeft;
  final void Function(FomaRtcException error)? onError;
}

/// Délai avant de relancer ICE quand la connexion média est coupée.
const _iceDisconnectGrace = Duration(seconds: 3);
const _iceRestartMax = 6;

/// Délai pendant lequel on garde l'appel si le pair perd sa signalisation sans raccrocher.
const _peerLeftGrace = Duration(seconds: 20);
const _statsInterval = Duration(seconds: 2);

/// Après une (re)connexion, temps laissé au pair pour dire s'il poursuit l'appel.
const _peerDecision = Duration(seconds: 5);

const _connected = RTCPeerConnectionState.RTCPeerConnectionStateConnected;
const _haveLocalOffer = RTCSignalingState.RTCSignalingStateHaveLocalOffer;

/// Identifiant ICE d'une description : il change à chaque relance ICE.
String? _iceUfrag(String sdp) => RegExp(r'^a=ice-ufrag:(\S+)', multiLine: true).firstMatch(sdp)?[1];

double? _number(Object? value) => value is num ? value.toDouble() : double.tryParse('$value');

/// Appel direct à deux (P2P, relayé par TURN si besoin), conçu pour les réseaux mobiles
/// instables : reconnexion de la signalisation, relance ICE après une coupure ou un changement
/// de réseau, et adaptation de la vidéo au débit (jusqu'à l'audio seul).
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
        // Si le média passe toujours (P2P), l'appel continue : seule la signalisation revient.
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

  /// Identifiant de NOTRE connexion média (change à chaque nouvelle connexion).
  String? _pcId;

  /// Identifiant de celle du pair, pour distinguer renégociation et nouvel appel.
  String? _remotePcId;

  /// Appel que nous avons oublié (application relancée) : ses relances sont ignorées.
  String? _forgottenPcId;

  /// Description distante appliquée, et son identifiant ICE.
  bool _remoteSet = false;
  String? _remoteUfrag;

  /// Vrai si l'état de l'appel est convenu avec le pair depuis notre dernière connexion.
  bool _peerReady = false;

  /// Participant arrivé pendant un appel : il est appelé dès que cet appel se termine.
  String? _waitingPeer;

  /// Vrai si nous avons créé l'offre initiale : c'est nous qui relançons ICE.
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

  /// Les messages sont traités un par un, dans l'ordre d'arrivée.
  Future<void> _inbox = Future.value();

  CallState get state => _state;
  bool get _mediaConnected => _pc?.connectionState == _connected;
  int get _minLevel => _profile == NetworkProfile.low ? 1 : 0;

  /// Demande micro et caméra, puis rejoint le salon. Un client s'utilise pour un seul appel.
  Future<void> start() async {
    _stopped = false;
    _setState(CallState.connecting);
    try {
      final stream = await _platform.getUserMedia(captureConstraints(
        audio: config.media.audio,
        video: config.media.video,
        low: _profile == NetworkProfile.low,
      ));
      // Raccroché pendant la demande d'accès : ne pas laisser la caméra allumée.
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

  /// Change de profil en cours d'appel (ex. bouton « Économie de données »).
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

  /// Relance manuellement la recherche de route média.
  void restartIce() => _enqueue(_triggerIceRestart);

  // -------------------------------------------------------------------------
  // Signalisation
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
        // Les anciens serveurs restent en place pour cette connexion.
      }
    }
    return fresh.signalingToken;
  }

  /// Retour du réseau ou passage Wi-Fi ↔ cellulaire : le WebSocket est lié à l'ancienne
  /// interface. On le rouvre d'abord, puis on relance ICE.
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
    // Relance demandée pendant la coupure, ou média toujours coupé.
    if (_restartPending || (_pc != null && !_mediaConnected)) await _triggerIceRestart();
  }

  void _signal(String type, String? target, {String? pcId}) =>
      _signaling.send('signal', {'type': type, 'target_id': target, if (pcId != null) 'pc_id': pcId});

  /// Un troisième participant attend la fin d'un appel qui fonctionne.
  bool _keepWaiting(String peer) {
    if (_remotePeerId == null || peer == _remotePeerId || !_mediaConnected) return false;
    _waitingPeer ??= peer;
    _signal('busy', peer);
    return true;
  }

  Future<void> _handle(String event, Payload payload) async {
    final sender = payload['sender_id'] as String?;
    // Un message relayé prouve que le pair est toujours dans le salon.
    if (sender != null && sender == _remotePeerId) _clearPeerLeft();

    switch (event) {
      case 'sfu_error':
        return _report(payload['reason'] as String, payload['detail'] as String?);
      case 'peer_joined':
        return _peerJoined(payload['participant_id'] as String);
      case 'peer_left':
        return _peerLeft(payload['participant_id'] as String, payload['reason'] as String?);
    }

    // Autre destinataire, ou nous-mêmes.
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
          // Les candidats peuvent arriver avant la description distante.
          _remoteSet ? await _addCandidate(candidate) : _pendingCandidates.add(candidate);
        }
      case 'signal':
        await _signalReceived(sender, payload['type'] as String?, payload['pc_id'] as String?);
    }
  }

  Future<void> _peerJoined(String peer) async {
    if (peer == config.participantId || _keepWaiting(peer)) return;
    // Celui qui est resté décide, celui qui revient attend : les offres ne se croisent pas.
    if (peer == _remotePeerId && _mediaConnected) {
      _clearPeerLeft();
      _peerReady = true;
      _signal('resume', peer, pcId: _pcId);
      // Sans relance prévue : il a pu manquer notre offre pendant sa coupure.
      return _restartPending ? _triggerIceRestart() : _resendPendingOffer();
    }
    // Le participant déjà présent appelle le nouvel arrivant.
    await _callPeer(peer);
  }

  Future<void> _offerReceived(String peer, String sdp, String? theirPcId) async {
    if (_keepWaiting(peer)) return;
    if (theirPcId != null && theirPcId == _forgottenPcId) return;
    final offering = await _pc?.getSignalingState() == _haveLocalOffer;
    // Arrivés en même temps, chacun a appelé l'autre : un seul côté cède. Une offre d'avant
    // notre reconnexion (_peerReady faux) cède toujours.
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
      // Collision d'offres : on cède et on accepte celle du pair.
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
    // Doublon (réponse à une offre renvoyée) : une vraie réponse à notre relance ICE porte de
    // nouveaux identifiants. L'appliquer casserait la relance en cours.
    if (_remoteSet && _iceUfrag(sdp) == _remoteUfrag) return;
    _remotePcId = theirPcId ?? _remotePcId;
    await _setRemote(pc, sdp, 'answer');
    await _applyLevel();
    if (_restartPending) await _triggerIceRestart();
  }

  Future<void> _signalReceived(String peer, String? type, String? theirPcId) async {
    if (type == 'busy') {
      if (peer != _remotePeerId) return;
      // Avec une réponse déjà reçue, un appel avait eu lieu : l'application doit le savoir.
      return _remotePcId != null ? _endCallWith(peer) : _closeConnection();
    }
    if (_remotePeerId == null && (type == 'resume' || type == 'ice_restart_request')) {
      // Application relancée : le pair poursuit un appel que nous avons oublié.
      _forgottenPcId = theirPcId;
      return _callPeer(peer);
    }
    if (peer != _remotePeerId) return;
    _peerReady = true;
    switch (type) {
      case 'resume':
        // Sans _remotePcId, notre propre appel est déjà en route.
        if (_remotePcId != null && (_restartPending || !_mediaConnected)) await _triggerIceRestart();
      case 'ice_restart_request':
        if (_isOfferer) {
          await _triggerIceRestart(fromPeer: true);
        } else if (!_mediaConnected && config.participantId.compareTo(peer) > 0) {
          // Aucun des deux ne se croit auteur de l'offre : un seul recommence l'appel.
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
    // Le média peut encore passer. Si l'appel est en train de s'établir, c'est la fin, annoncée
    // en retard, de la connexion précédente du pair : couper ici bloquerait les deux côtés.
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
  // Connexion média, relance ICE
  // -------------------------------------------------------------------------

  /// Démarre un nouvel appel, en abandonnant toute connexion précédente.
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

  /// Relance la recherche de route média sans couper l'appel. Seul l'auteur de l'offre
  /// initiale relance ; l'autre le lui demande.
  Future<void> _triggerIceRestart({bool fromPeer = false}) async {
    final pc = _pc;
    if (pc == null || _remotePeerId == null) return;
    if (!_signaling.joined) {
      _restartPending = true;
      return;
    }
    if (!_peerReady && (_decision?.isActive ?? false)) {
      // Le pair va dire s'il poursuit l'appel ; s'il reste muet, on relance quand même.
      _restartPending = true;
      return _scheduleIceRestart(_peerDecision);
    }
    // Seules les relances faites média coupé comptent comme des échecs.
    if (!_mediaConnected) {
      if (_iceRestarts >= _iceRestartMax) return _report('media_unreachable', 'vérifiez le réseau et le relais TURN');
      _iceRestarts += 1;
      _setState(CallState.reconnecting);
    }
    if (!_isOfferer) {
      _restartPending = false;
      return _signal('ice_restart_request', _remotePeerId);
    }
    if (await pc.getSignalingState() != RTCSignalingState.RTCSignalingStateStable) {
      // Offre restée sans réponse : on la renvoie, et on relance avec les adresses à jour dès
      // que la réponse arrive.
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

  /// Réparation des pertes toujours ; silences presque gratuits sauf en profil `high`.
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
      debugPrint('[FomaRTC] Candidat ICE rejeté : $e');
    }
  }

  void _resetConnection(String peer) {
    // Des candidats du nouveau pair ont pu arriver avant son offre.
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

  /// Renvoie `false` si l'appel a été abandonné pendant la création.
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
          // Souvent passager en mobile : on laisse une chance avant de relancer.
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
        // Pair disparu du serveur ET du média, et quelqu'un attend : inutile de patienter.
        if (_waitingPeer != null && _peerLeftTimer != null) _endCallWith(_remotePeerId!);
      }
    };
    for (final track in stream.getTracks()) {
      await pc.addTrack(track, stream);
    }
    return _pc == pc;
  }

  // -------------------------------------------------------------------------
  // Qualité adaptative
  // -------------------------------------------------------------------------

  /// Applique le niveau courant à la vidéo envoyée (débit, résolution, coupure).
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
        // Sur réseau faible, on préfère garder la fluidité et sacrifier la netteté.
        params.degradationPreference = RTCDegradationPreference.MAINTAIN_FRAMERATE;
        await sender.setParameters(params);
      }
    } catch (e) {
      debugPrint('[FomaRTC] Réglage vidéo refusé : $e');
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
        debugPrint('[FomaRTC] Statistiques indisponibles : $e');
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
        // La vidéo est la plus représentative ; l'audio sert si la vidéo est coupée.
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
