import 'dart:convert';

import 'package:flutter_test/flutter_test.dart';
import 'package:fomartc/fomartc.dart';
import 'package:http/http.dart' as http;
import 'package:http/testing.dart';

void main() {
  test('joinRoomSession posts to /api/rooms/:roomId/join', () async {
    final requests = <http.Request>[];
    final client = MockClient((request) async {
      requests.add(request);
      return http.Response(
        jsonEncode({'participant_id': 'alice', 'signaling_token': 't', 'mode': 'video_sfu', 'media': 'audio_only'}),
        201,
      );
    });

    for (final base in ['http://localhost:8080/api', 'http://localhost:8080/api/']) {
      final session = await joinRoomSession(base, 'room-1', participantId: 'alice', apiKey: 'k', client: client);
      expect(session.signalingToken, 't');
      expect(session.isGroup, isTrue);
      expect(session.media, MediaProfile.audioOnly);
    }

    for (final request in requests) {
      expect(request.method, 'POST');
      expect(request.url.toString(), 'http://localhost:8080/api/rooms/room-1/join');
      expect(request.headers['x-api-key'], 'k');
      expect(jsonDecode(request.body), {'participant_id': 'alice'});
    }
  });

  test('a refused request throws join_failed with the HTTP status', () {
    final client = MockClient((_) async => http.Response('{}', 404));
    expect(
      joinRoomSession('http://localhost:8080', 'room-1', client: client),
      throwsA(isA<FomaRtcException>()
          .having((e) => e.reason, 'reason', 'join_failed')
          .having((e) => e.detail, 'detail', 'HTTP 404')),
    );
  });
}
