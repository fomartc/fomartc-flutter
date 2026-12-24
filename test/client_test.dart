import 'package:fake_async/fake_async.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:flutter_webrtc/flutter_webrtc.dart';
import 'package:fomartc/fomartc.dart';

import 'fakes.dart';

const connected = RTCPeerConnectionState.RTCPeerConnectionStateConnected;

class Call {
  Call(this.async) {
    client = FomaRtcClient(
      FomaRtcConfig(
        signalingUrl: 'wss://x/socket/websocket',
        roomId: 'r1',
        participantId: 'me',
        token: 't1',
        onStateChange: (s) => log.add('state ${s.name}'),
        onRemoteStream: (_) => log.add('stream'),
        onPeerLeft: (id) => log.add('left $id'),
        onRemoteVideoPaused: (p) => log.add('paused $p'),
        onNetworkQuality: qualities.add,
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
  final qualities = <NetworkQuality>[];
  late final FomaRtcClient client;

  FakeSocket get ws => platform.sockets.last;
  FakeConnection get pc => platform.connections.last;

  void push(String event, [Json payload = const {}]) => ws.push(async, event, payload);
  void accept() => push('phx_reply', {'status': 'ok', 'response': <String, dynamic>{}});
  void from(String peer, String event, Json payload) =>
      push(event, {...payload, 'sender_id': peer, 'target_id': 'me'});

  /// Appel établi avec bob, à notre initiative.
  void establish() {
    push('peer_joined', {'participant_id': 'bob'});
    from('bob', 'answer', {'sdp': 'a=ice-ufrag:b1', 'pc_id': 'B'});
    pc.become(async, connected);
  }
}

void call(String name, void Function(FakeAsync async) body) => test(name, () => fakeAsync(body));

void main() {
  call('appelle le nouvel arrivant', (async) {
    final c = Call(async)..establish();
    final offer = c.ws.events('offer').single;
    expect(offer['target_id'], 'bob');
    expect(offer['pc_id'], isNotEmpty);
    expect(c.log, ['state connecting', 'state connected']);
    c.pc.receive('0');
    expect(c.log.last, 'stream');
  });

  call('répond à une offre, avec les candidats arrivés avant elle', (async) {
    final c = Call(async)
      ..from('bob', 'ice_candidate', {
        'candidate': {'candidate': 'c1', 'sdpMid': '0', 'sdpMLineIndex': 0},
      })
      ..from('bob', 'offer', {'sdp': 'o', 'pc_id': 'B'});
    expect(c.ws.events('answer').single['target_id'], 'bob');
    expect(c.pc.candidates.single.candidate, 'c1');
  });

  call('offres croisées : un seul côté cède', (async) {
    final c = Call(async)..push('peer_joined', {'participant_id': 'bob'});
    // « me » > « bob » : notre offre est gardée.
    c.from('bob', 'offer', {'sdp': 'o', 'pc_id': 'B'});
    expect(c.ws.events('answer'), isEmpty);
    expect(c.platform.connections, hasLength(1));

    final d = Call(async)..push('peer_joined', {'participant_id': 'zoe'});
    d.from('zoe', 'offer', {'sdp': 'o', 'pc_id': 'Z'});
    expect(d.ws.events('answer'), hasLength(1));
  });

  call('un troisième attend la fin de l’appel', (async) {
    final c = Call(async)..establish();
    c.push('peer_joined', {'participant_id': 'eve'});
    expect(c.ws.events('signal').single, {'type': 'busy', 'target_id': 'eve'});
    c.push('peer_left', {'participant_id': 'bob', 'reason': 'hangup'});
    expect(c.log.last, 'left bob');
    expect(c.ws.events('offer').last['target_id'], 'eve');
  });

  call('média coupé : ICE relancé après 3 s, une réponse en double est ignorée', (async) {
    final c = Call(async)..establish();
    c.pc
      ..become(async, RTCPeerConnectionState.RTCPeerConnectionStateDisconnected)
      ..ice(async, RTCIceConnectionState.RTCIceConnectionStateDisconnected);
    expect(c.log.last, 'state reconnecting');
    async.elapse(const Duration(seconds: 3));
    expect(c.pc.iceRestarts, 1);
    expect(c.ws.events('offer'), hasLength(2));
    c.from('bob', 'answer', {'sdp': 'a=ice-ufrag:b1', 'pc_id': 'B'});
    expect(c.pc.signaling, RTCSignalingState.RTCSignalingStateHaveLocalOffer);
    c.from('bob', 'answer', {'sdp': 'a=ice-ufrag:b2', 'pc_id': 'B'});
    expect(c.pc.signaling, RTCSignalingState.RTCSignalingStateStable);
  });

  call('changement de réseau : signalisation rouverte, puis ICE relancé, appel gardé', (async) {
    final c = Call(async)..establish();
    c.platform.network.add(null);
    async.elapse(const Duration(milliseconds: 1));
    expect(c.platform.sockets, hasLength(2));
    c.accept();
    c.from('bob', 'signal', {'type': 'resume', 'pc_id': 'B'});
    expect(c.pc.iceRestarts, 1);
    expect(c.platform.connections, hasLength(1));
    expect(c.log, isNot(contains('state reconnecting')));
  });

  call('le pair perd sa signalisation : l’appel est gardé tant que le média passe', (async) {
    final c = Call(async)..establish();
    c.push('peer_left', {'participant_id': 'bob', 'reason': 'disconnect'});
    async.elapse(const Duration(seconds: 14));
    c.push('peer_joined', {'participant_id': 'bob'});
    expect(c.ws.events('signal').last['type'], 'resume');
    expect(c.log, isNot(contains('left bob')));
  });

  call('vidéo du pair coupée puis rétablie', (async) {
    final c = Call(async)..establish();
    c.from('bob', 'signal', {'type': 'video_paused'});
    c.from('bob', 'signal', {'type': 'video_resumed'});
    expect(c.log.sublist(c.log.length - 2), ['paused true', 'paused false']);
  });

  call('statistiques natives, nombres ou textes', (async) {
    final c = Call(async)..establish();
    c.pc.stats = [
      StatsReport('T', 'transport', 0, {'selectedCandidatePairId': 'P'}),
      StatsReport('P', 'candidate-pair', 0, {'localCandidateId': 'L', 'availableOutgoingBitrate': '800000'}),
      StatsReport('L', 'local-candidate', 0, {'candidateType': 'relay'}),
      StatsReport('R', 'remote-inbound-rtp', 0, {'kind': 'video', 'fractionLost': 0.05, 'roundTripTime': '0.2'}),
      StatsReport('I', 'inbound-rtp', 0, {'kind': 'video', 'packetsLost': 10, 'packetsReceived': '90'}),
    ];
    async.elapse(const Duration(seconds: 2));
    final q = c.qualities.single;
    expect((q.availableKbps, q.rttMs, q.lossPct, q.recvLossPct), (800, 200, 5.0, 10.0));
    expect(q.relayed, isTrue);
    expect(q.level, QualityLevelName.good);
  });

  call('salon refusé ou identifiant repris ailleurs : fin sans nouvelle tentative', (async) {
    final c = Call(async)
      ..establish()
      ..push('phx_close');
    expect(c.log.sublist(c.log.length - 2), ['error replaced', 'state disconnected']);
    async.elapse(const Duration(minutes: 1));
    expect(c.platform.sockets, hasLength(1));
    expect(async.pendingTimers, isEmpty);
  });

  call('raccrocher libère tout', (async) {
    final c = Call(async)..establish();
    final tracks = [for (final t in c.pc.lines) t.sender.track! as FakeTrack];
    c.client.hangup();
    async.flushMicrotasks();
    expect(c.ws.events('leave'), hasLength(1));
    expect(tracks.every((t) => t.stopped), isTrue);
    expect(c.pc.closed && c.ws.closed, isTrue);
    expect(async.pendingTimers, isEmpty);
  });
}
