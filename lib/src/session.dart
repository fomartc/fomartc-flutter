import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;

/// Media allowed in the room, set by the project and enforced by the server.
enum MediaProfile {
  audioVideo('audio_video'),
  audioOnly('audio_only'),
  videoOnly('video_only');

  const MediaProfile(this.wire);

  /// Name used by the server.
  final String wire;

  bool get audio => this != videoOnly;
  bool get video => this != audioOnly;
}

/// - [auto]: 640×360 video, continuously adapted to the network (default);
/// - [low]: 3G or weak network, 320×240 at 15 fps;
/// - [high]: reliable network, no savings.
enum NetworkProfile { auto, low, high }

enum CallState { connecting, connected, reconnecting, disconnected }

/// [reason] is stable: see the list in the README.
class FomaRtcException implements Exception {
  const FomaRtcException(this.reason, [this.detail]);

  final String reason;
  final String? detail;

  @override
  String toString() => detail == null ? reason : '$reason : $detail';
}

/// Response of `POST /api/rooms/:roomId/join`.
class JoinRoomSession {
  const JoinRoomSession({
    required this.participantId,
    required this.signalingToken,
    this.iceServers = const [],
    this.mode,
    this.media = MediaProfile.audioVideo,
  });

  factory JoinRoomSession.fromJson(Map<String, dynamic> json) => JoinRoomSession(
        participantId: json['participant_id'] as String,
        signalingToken: json['signaling_token'] as String,
        iceServers: [
          for (final server in json['ice_servers'] as List? ?? const []) Map<String, dynamic>.from(server as Map),
        ],
        mode: json['mode'] as String?,
        media: MediaProfile.values.firstWhere(
          (m) => m.wire == json['media'],
          orElse: () => MediaProfile.audioVideo,
        ),
      );

  final String participantId;
  final String signalingToken;
  final List<Map<String, dynamic>> iceServers;
  final String? mode;
  final MediaProfile media;

  /// True: use `FomaRtcGroupClient`. False: `FomaRtcClient`.
  bool get isGroup => mode == 'video_sfu';
}

/// A request stuck on 3G would otherwise block reconnection.
const requestTimeout = Duration(seconds: 15);

/// Asks the API for a signaling token and TURN credentials.
///
/// [apiBaseUrl] includes the `/api` prefix, e.g. `https://rtc.example.com/api`.
///
/// In production, call this endpoint from YOUR server instead (the API key must never
/// be shipped in an app), then read its response with [JoinRoomSession.fromJson].
Future<JoinRoomSession> joinRoomSession(
  String apiBaseUrl,
  String roomId, {
  String? participantId,
  String? apiKey,
  http.Client? client,
}) async {
  final base = apiBaseUrl.replaceFirst(RegExp(r'/$'), '');
  final res = await (client?.post ?? http.post)(
    Uri.parse('$base/rooms/${Uri.encodeComponent(roomId)}/join'),
    headers: {'Content-Type': 'application/json', if (apiKey != null) 'x-api-key': apiKey},
    body: jsonEncode({if (participantId != null) 'participant_id': participantId}),
  ).timeout(requestTimeout);
  if (res.statusCode < 200 || res.statusCode > 299) {
    throw FomaRtcException('join_failed', 'HTTP ${res.statusCode}');
  }
  return JoinRoomSession.fromJson(jsonDecode(utf8.decode(res.bodyBytes)) as Map<String, dynamic>);
}
