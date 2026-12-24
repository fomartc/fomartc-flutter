import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:web_socket_channel/web_socket_channel.dart';

import 'platform.dart';
import 'session.dart';

typedef Payload = Map<String, dynamic>;

/// Two unanswered heartbeats = dead connection, detected within 30 s.
const _heartbeat = Duration(seconds: 15);
const _connectTimeout = Duration(seconds: 15);
const _reconnectBaseMs = 1000;
const _reconnectMaxMs = 15000;

/// Phoenix room (WebSocket, v2 serializer) with automatic reconnection.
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

  /// Called before each reconnection; returns the new token.
  final Future<String?> Function() refresh;
  final void Function() onJoined;

  /// Connection lost: a new attempt is scheduled.
  final void Function() onLost;

  /// Final end: room access denied, or same identifier connected elsewhere.
  final void Function(String reason) onClosed;
  final void Function(String event, Payload payload) onEvent;

  WebSocketChannel? _ws;
  bool _open = false;
  bool _joined = false;
  bool _stopped = false;
  int _ref = 0;
  int _attempts = 0;

  /// Number of the current attempt: only the latest one counts.
  int _attemptId = 0;
  bool _awaitingPong = false;
  Timer? _heartbeatTimer;
  Timer? _retry;

  bool get joined => _joined;

  /// First connection; fails if the server is unreachable or rejects the token.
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

  /// The call works: the next outage starts again with a short delay.
  void healthy() => _attempts = 0;

  /// Starts over with a new connection and a fresh token.
  void reconnect({bool immediately = false}) {
    if (_stopped) return;
    _drop();
    if (immediately) {
      _retry?.cancel();
      _retry = null;
    }
    if (_retry != null) return;
    onLost();
    // Growing delay with jitter, to avoid flooding the server after a general outage.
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
    // Before `ready`: a connection failure also arrives through the stream.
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
      throw const FomaRtcException('signaling_unreachable', 'server unreachable or token rejected');
    }
    // Dropped on purpose in the meantime.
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
        // Taking the place back would make two devices fight forever.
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

  /// Without waiting for the close, which can take a while on a dead link.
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
