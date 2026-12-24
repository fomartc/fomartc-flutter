import 'dart:convert';

import 'package:fake_async/fake_async.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:flutter_webrtc/flutter_webrtc.dart';
import 'package:fomartc/fomartc.dart';

import 'fakes.dart';

const connected = RTCPeerConnectionState.RTCPeerConnectionStateConnected;

class Call {
  Call(
    this.async, {
    MediaProfile media = MediaProfile.audioVideo,
    bool publish = true,
    Future<JoinRoomSession> Function()? refreshSession,
  }) {
    client = FomaRtcGroupClient(
      GroupConfig(
        signalingUrl: 'wss://x/socket/websocket',
        roomId: 'r1',
        participantId: 'me',
        token: 't1',
        media: media,
        publish: publish,
        refreshSession: refreshSession,
        onStateChange: (s) => log.add('state ${s.name}'),
        onTrackAdded: (t) => log.add('added ${t.id}'),
        onTrackRemoved: (t) => log.add('removed ${t.id}'),
        onTrackMuted: (t) => log.add('muted ${t.muted}'),
        onTrackQuality: (t, q) => log.add('quality ${q.name}'),
        onParticipantJoined: (id) => log.add('joined $id'),
        onParticipantLeft: (id) => log.add('left $id'),
        onMessage: (m) => log.add('message ${m.from} ${m.topic} ${m.data}'),
        onError: (e) => log.add('error ${e.reason}'),
      ),
      platform: platform,
    );
    client.start();
    async.flushMicrotasks();
    accept();
  }

  final FakeAsync async;
  final platform = FakePlatform();
  final log = <String>[];
  late final FomaRtcGroupClient client;

  FakeSocket get ws => platform.sockets.last;
  FakeConnection get publisher => platform.connections[platform.connections.length - 2];
  FakeConnection get subscriber => platform.connections.last;

  void push(String event, [Json payload = const {}]) => ws.push(async, event, payload);

  void accept() {
    push('phx_reply', {'status': 'ok', 'response': <String, dynamic>{}});
    push('sfu_joined');
  }

  void share() {
    client.startScreenShare();
    async.flushMicrotasks();
  }
}

void call(String name, void Function(FakeAsync async) body) => test(name, () => fakeAsync(body));

Json info({String id = 'bob:1', String from = 'bob', String? mid = '0', bool muted = false}) =>
    {'track_id': id, 'participant_id': from, 'kind': 'video', 'source': 'camera', 'mid': mid, 'muted': muted};

void main() {
  call('joins, then publishes microphone and camera', (async) {
    final c = Call(async);
    expect(c.ws.uri.queryParameters, {'vsn': '2.0.0', 'participant_id': 'me', 'token': 't1'});
    expect(c.ws.events('sfu_join'), hasLength(1));
    expect(c.ws.events('sfu_offer').single['tracks'], [
      {'mid': '1', 'source': 'microphone'},
      {'mid': '2', 'source': 'camera'},
    ]);
    expect(c.publisher.channel!.label, 'fomartc');
    expect(c.publisher.lines[1].init!.sendEncodings!.map((e) => e.rid), ['q', 'f']);
    c.publisher.become(async, connected);
    expect(c.log, ['state connecting', 'state connected']);
  });

  call('captures only the allowed media', (async) {
    final c = Call(async, media: MediaProfile.audioOnly);
    expect(c.platform.captured!['video'], false);
    expect(c.ws.events('sfu_offer').single['tracks'], [
      {'mid': '1', 'source': 'microphone'},
    ]);
  });

  call('without publishing, the sending connection still exists (messages)', (async) {
    final c = Call(async, publish: false);
    expect(c.platform.captured, isNull);
    expect(c.ws.events('sfu_offer').single['tracks'], isEmpty);
    expect(c.client.sendMessage('chat', 'salut', to: 'bob'), isTrue);
    expect(jsonDecode(c.publisher.channel!.sent.single), {'topic': 'chat', 'data': 'salut', 'to': 'bob'});
    expect(() => c.client.sendMessage('chat', 'é' * 9000), throwsA(isA<FomaRtcException>()));
    c.publisher.channel!.onMessage!(RTCDataChannelMessage('{"from":"bob","topic":"chat","data":1}'));
    expect(c.log.last, 'message bob chat 1');
  });

  call('one offer at a time', (async) {
    final c = Call(async)..share();
    expect(c.ws.events('sfu_offer'), hasLength(1));
    c.push('sfu_answer', {'sdp': 'a'});
    expect(c.ws.events('sfu_offer'), hasLength(2));
    expect((c.ws.events('sfu_offer').last['tracks'] as List).last, {'mid': '3', 'source': 'screen'});
  });

  call('a second screen share reuses the same line', (async) {
    final c = Call(async)..push('sfu_answer', {'sdp': 'a'});
    c
      ..share()
      ..push('sfu_answer', {'sdp': 'a'});
    c.client.stopScreenShare();
    expect(c.ws.events('sfu_track_state').last, {'mid': '3', 'state': 'ended'});
    async.flushMicrotasks();
    expect(c.publisher.lines[2].sender.track, isNull);
    c.share();
    expect(c.publisher.lines, hasLength(3));
    expect(c.ws.events('sfu_track_state').last, {'mid': '3', 'state': 'active'});
    expect(c.publisher.lines[2].sender.track, isNotNull);
  });

  call('remote tracks follow the server list', (async) {
    final c = Call(async);
    final track = c.subscriber.receive('0');
    c.push('sfu_offer', {
      'sdp': 'o',
      'tracks': [info(), info(id: 'bob:2', mid: null)],
    });
    expect(c.ws.events('sfu_answer'), [
      {'sdp': 'answer'},
    ]);
    expect(c.log.sublist(1), ['joined bob', 'added bob:1']);
    expect(c.client.tracks.single.track, track);

    c.push('sfu_tracks', {
      'tracks': [info(muted: true)],
    });
    expect(c.log.last, 'muted true');
    c.push('sfu_quality', {'track_id': 'bob:1', 'quality': 'paused'});
    expect(c.log.last, 'quality paused');

    // Same line, different track: the old one goes away before the new one arrives.
    c.push('sfu_tracks', {
      'tracks': [info(id: 'eve:1', from: 'eve')],
    });
    expect(c.log.sublist(c.log.length - 3), ['removed bob:1', 'joined eve', 'added eve:1']);
  });

  call('a track may arrive after the list that announces it', (async) {
    final c = Call(async)
      ..push('sfu_offer', {
        'sdp': 'o',
        'tracks': [info()],
      });
    expect(c.client.tracks, isEmpty);
    c.subscriber.receive('0');
    expect(c.log.last, 'added bob:1');
  });

  call('muting the microphone notifies the server, before the offer if needed', (async) {
    final c = Call(async);
    c.client.setMuted(TrackSource.microphone, true);
    expect(c.publisher.lines[0].sender.track!.enabled, isFalse);
    expect(c.ws.events('sfu_track_state').single, {'mid': '1', 'state': 'muted'});
    c.push('sfu_joined');
    final order = [for (final m in c.ws.sent) m[3]];
    expect(order.lastIndexOf('sfu_track_state'), lessThan(order.lastIndexOf('sfu_offer')));
  });

  call('SFU unavailable: new connection with a fresh token, then publishes again', (async) {
    var refreshed = 1;
    final c = Call(
      async,
      refreshSession: () async => JoinRoomSession(participantId: 'me', signalingToken: 't${++refreshed}'),
    );
    final old = c.ws..push(async, 'sfu_error', {'reason': 'sfu_unavailable'});
    expect(c.log.last, 'state reconnecting');
    expect(old.closed, isTrue);
    async.elapse(const Duration(seconds: 1));
    expect(c.platform.sockets, hasLength(2));
    expect(c.ws.uri.queryParameters['token'], 't2');
    c.accept();
    expect(c.ws.events('sfu_offer').single['tracks'], hasLength(2));
  });

  call('a connection that cannot be created is reported, then retried', (async) {
    final c = Call(async);
    c.platform.failConnection = true;
    c.push('sfu_joined');
    expect(c.log.sublist(c.log.length - 2), ['error client_error', 'state reconnecting']);
    async.elapse(const Duration(seconds: 1));
    expect(c.platform.sockets, hasLength(2));
  });

  call('late answer or media: the connection is restarted', (async) {
    final c = Call(async);
    async.elapse(const Duration(seconds: 14));
    c.push('sfu_speakers', {'speakers': <String>[]});
    expect(c.platform.sockets, hasLength(1));
    async.elapse(const Duration(seconds: 3));
    expect(c.platform.sockets, hasLength(2));
  });

  call('dead connection: detected by the missing heartbeat reply', (async) {
    final c = Call(async)..push('sfu_answer', {'sdp': 'a'});
    c.publisher.become(async, connected);
    async.elapse(const Duration(seconds: 29));
    expect(c.platform.sockets, hasLength(1));
    async.elapse(const Duration(seconds: 2));
    expect(c.platform.sockets, hasLength(2));
  });

  call('network change: reconnects at once', (async) {
    final c = Call(async);
    c.platform.network.add(null);
    async.elapse(const Duration(milliseconds: 1));
    expect(c.platform.sockets, hasLength(2));
  });

  for (final (event, payload, reason) in [
    ('sfu_error', {'reason': 'room_full'}, 'room_full'),
    ('phx_close', <String, dynamic>{}, 'replaced'),
  ]) {
    call('$reason: ends without retrying', (async) {
      final c = Call(async)..push(event, payload);
      expect(c.log.sublist(c.log.length - 2), ['error $reason', 'state disconnected']);
      expect(c.publisher.closed, isTrue);
      async.elapse(const Duration(minutes: 1));
      expect(c.platform.sockets, hasLength(1));
    });
  }

  call('media forbidden: reported, the call goes on', (async) {
    final c = Call(async)..push('sfu_error', {'reason': 'media_forbidden', 'detail': 'screen'});
    expect(c.log.last, 'error media_forbidden');
    expect(c.ws.closed, isFalse);
  });

  call('presence: announce, departure, and absentees after an outage', (async) {
    final c = Call(async)..push('peer_joined', {'participant_id': 'bob'});
    expect(c.ws.events('peer_announce'), hasLength(1));
    c.push('peer_announce', {'participant_id': 'eve'});
    c.push('peer_left', {'participant_id': 'bob'});
    expect(c.log.last, 'left bob');
    c.push('sfu_error', {'reason': 'timeout'});
    async.elapse(const Duration(seconds: 1));
    c.push('phx_reply', {'status': 'ok', 'response': <String, dynamic>{}});
    async.elapse(const Duration(seconds: 5));
    expect(c.log.last, 'left eve');
  });

  call('hanging up releases everything', (async) {
    final c = Call(async);
    final mic = c.publisher.lines[0].sender.track! as FakeTrack;
    c.client.hangup();
    async.flushMicrotasks();
    expect(c.ws.events('leave'), hasLength(1));
    expect(mic.stopped, isTrue);
    expect(c.publisher.closed && c.subscriber.closed && c.ws.closed, isTrue);
    expect(c.log.last, 'state disconnected');
    expect(async.pendingTimers, isEmpty);
  });
}
