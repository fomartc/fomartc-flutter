import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;

/// Médias autorisés dans le salon, fixés par le projet et appliqués par le serveur.
enum MediaProfile {
  audioVideo('audio_video'),
  audioOnly('audio_only'),
  videoOnly('video_only');

  const MediaProfile(this.wire);

  /// Nom utilisé par le serveur.
  final String wire;

  bool get audio => this != videoOnly;
  bool get video => this != audioOnly;
}

/// - [auto] : vidéo 640×360 adaptée en continu au réseau (par défaut) ;
/// - [low] : réseau 3G ou faible, 320×240 à 15 i/s ;
/// - [high] : réseau fiable, pas d'économie.
enum NetworkProfile { auto, low, high }

enum CallState { connecting, connected, reconnecting, disconnected }

/// [reason] est stable : voir la liste dans le README.
class FomaRtcException implements Exception {
  const FomaRtcException(this.reason, [this.detail]);

  final String reason;
  final String? detail;

  @override
  String toString() => detail == null ? reason : '$reason : $detail';
}

/// Réponse de `POST /api/rooms/:roomId/join`.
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

  /// Vrai : utiliser `FomaRtcGroupClient`. Faux : `FomaRtcClient`.
  bool get isGroup => mode == 'video_sfu';
}

/// Une requête figée en 3G bloquerait sinon la reconnexion.
const requestTimeout = Duration(seconds: 15);

/// Demande à l'API un jeton de signalisation et des identifiants TURN.
///
/// En production, appelez plutôt cet endpoint depuis VOTRE serveur (la clé API ne doit jamais
/// être livrée dans une application), puis lisez sa réponse avec [JoinRoomSession.fromJson].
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
