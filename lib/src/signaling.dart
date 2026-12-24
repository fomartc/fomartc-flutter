import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:web_socket_channel/web_socket_channel.dart';

import 'platform.dart';
import 'session.dart';

typedef Payload = Map<String, dynamic>;

/// Deux battements sans réponse = connexion morte, détectée en 30 s au plus.
const _heartbeat = Duration(seconds: 15);
const _connectTimeout = Duration(seconds: 15);
const _reconnectBaseMs = 1000;
const _reconnectMaxMs = 15000;

/// Salon Phoenix (WebSocket, sérialiseur v2) avec reconnexion automatique.
class Signaling {
  Signaling({
    required this.platform,
    required this.url,
    required this.roomId,
    required this.participantId,
    required this.token,
    required this.refresh,
    required this.onJoined,
    required this.onLost,
    required this.onClosed,
    required this.onEvent,
  });

  final RtcPlatform platform;
  final String url;
  final String roomId;
  final String participantId;
  String? token;

  /// Appelé avant chaque reconnexion ; renvoie le nouveau jeton.
  final Future<String?> Function() refresh;
  final void Function() onJoined;

  /// Connexion perdue : une nouvelle tentative est prévue.
  final void Function() onLost;

  /// Fin définitive : salon refusé, ou même identifiant connecté ailleurs.
  final void Function(String reason) onClosed;
  final void Function(String event, Payload payload) onEvent;

  WebSocketChannel? _ws;
  bool _open = false;
  bool _joined = false;
  bool _stopped = false;
  int _ref = 0;
  int _attempts = 0;

  /// Numéro de l'essai en cours : seul le plus récent compte.
  int _attemptId = 0;
  bool _awaitingPong = false;
  Timer? _heartbeatTimer;
  Timer? _retry;

  bool get joined => _joined;

  /// Première connexion ; échoue si le serveur est injoignable ou refuse le jeton.
  Future<void> connect() => _connect();

  void close() {
    send('leave', {});
    _stopped = true;
    _attemptId += 1;
    _retry?.cancel();
    _drop();
  }

  void send(String event, Payload payload) {
    if (_joined) _write('room:$roomId', event, payload, '1');
  }

  /// L'appel fonctionne : la prochaine coupure repart avec un délai court.
  void healthy() => _attempts = 0;

  /// Repart d'une nouvelle connexion, avec un jeton frais.
  void reconnect({bool immediately = false}) {
    if (_stopped) return;
    _drop();
    if (immediately) {
      _retry?.cancel();
      _retry = null;
    }
    if (_retry != null) return;
    onLost();
    // Délai croissant avec aléa, pour ne pas saturer le serveur après une coupure générale.
    final base = min(_reconnectBaseMs << min(_attempts, 10), _reconnectMaxMs);
    _attempts += 1;
    final delay = immediately ? 0 : base ~/ 2 + Random().nextInt(base ~/ 2);
    _retry = Timer(Duration(milliseconds: delay), () {
      _retry = null;
      unawaited(_reopen());
    });
  }

  Future<void> _reopen() async {
    final id = ++_attemptId;
    try {
      final fresh = await refresh().timeout(requestTimeout);
      if (_stopped || id != _attemptId) return;
      token = fresh ?? token;
      await _connect();
    } catch (_) {
      if (id == _attemptId) reconnect();
    }
  }

  Future<void> _connect() async {
    final uri = Uri.parse(url);
    final ws = platform.connectSocket(uri.replace(queryParameters: {
      ...uri.queryParameters,
      'vsn': '2.0.0',
      'participant_id': participantId,
      if (token != null) 'token': token,
    }));
    _ws = ws;
    // Avant `ready` : un échec de connexion arrive aussi par le flux.
    ws.stream.listen(
      (data) => _message(ws, data),
      onError: (_) {},
      onDone: () {
        if (_ws == ws && _open) reconnect();
      },
    );
    try {
      await ws.ready.timeout(_connectTimeout);
    } catch (_) {
      unawaited(_closeSocket(ws));
      if (_ws != ws) return;
      _ws = null;
      throw const FomaRtcException('signaling_unreachable', 'serveur injoignable ou jeton refusé');
    }
    // Abandonné volontairement entre-temps.
    if (_ws != ws) return;
    _open = true;
    _startHeartbeat();
    _write('room:$roomId', 'phx_join', {'participant_id': participantId}, '1');
  }

  void _message(WebSocketChannel ws, Object? data) {
    if (_ws != ws || data is! String) return;
    _awaitingPong = false;
    final Object? message;
    try {
      message = jsonDecode(data);
    } on FormatException {
      return;
    }
    if (message case [final Object? joinRef, _, final String topic, final String event, final Payload payload]
        when topic == 'room:$roomId') {
      _receive(joinRef, event, payload);
    }
  }

  void _receive(Object? joinRef, String event, Payload payload) {
    switch (event) {
      case 'phx_reply':
        final response = payload['response'];
        final reason = response is Map && response['reason'] is String ? response['reason'] as String : 'refused';
        if (_joined) {
          if (payload['status'] == 'error') onEvent('sfu_error', {'reason': reason});
        } else if (joinRef == '1' && payload['status'] == 'ok') {
          _joined = true;
          onJoined();
        } else if (joinRef == '1') {
          _end(reason);
        }
      case 'phx_close':
        // Reprendre la place ferait se battre deux appareils sans fin.
        _end('replaced');
      case 'phx_error':
        reconnect();
      default:
        onEvent(event, payload);
    }
  }

  void _end(String reason) {
    _stopped = true;
    _drop();
    onClosed(reason);
  }

  void _write(String topic, String event, Payload payload, String? joinRef) {
    if (!_open) return;
    _ref += 1;
    _ws?.sink.add(jsonEncode([joinRef, '$_ref', topic, event, payload]));
  }

  void _startHeartbeat() {
    _heartbeatTimer?.cancel();
    _awaitingPong = false;
    _heartbeatTimer = Timer.periodic(_heartbeat, (_) {
      if (_awaitingPong) return reconnect();
      _awaitingPong = true;
      _write('phoenix', 'heartbeat', {}, null);
    });
  }

  /// Sans attendre la fermeture, qui peut durer sur un lien mort.
  void _drop() {
    _heartbeatTimer?.cancel();
    final ws = _ws;
    _ws = null;
    _open = false;
    _joined = false;
    if (ws != null) unawaited(_closeSocket(ws));
  }

  Future<void> _closeSocket(WebSocketChannel ws) async {
    try {
      await ws.sink.close();
    } catch (_) {}
  }
}
