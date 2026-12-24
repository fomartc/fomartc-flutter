import 'dart:async';
import 'dart:convert';

import 'package:fake_async/fake_async.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:flutter_webrtc/flutter_webrtc.dart';
import 'package:fomartc/src/platform.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

typedef Json = Map<String, dynamic>;

class FakePlatform extends RtcPlatform {
  final sockets = <FakeSocket>[];
  final connections = <FakeConnection>[];
  final network = StreamController<void>.broadcast();
  Json? captured;

  /// Échec de la prochaine création de connexion.
  bool failConnection = false;

  @override
  WebSocketChannel connectSocket(Uri uri) {
    final socket = FakeSocket(uri);
    sockets.add(socket);
    return socket;
  }

  @override
  Future<RTCPeerConnection> createPeerConnection(List<Json> iceServers) async {
    if (failConnection) {
      failConnection = false;
      throw StateError('création refusée');
    }
    final pc = FakeConnection();
    connections.add(pc);
    return pc;
  }

  @override
  Future<MediaStream> getUserMedia(Json constraints) async {
    captured = constraints;
    return FakeStream([
      if (constraints['audio'] != false) FakeTrack('audio'),
      if (constraints['video'] != false) FakeTrack('video'),
    ]);
  }

  @override
  Future<MediaStream> getDisplayMedia(Json constraints) async => FakeStream([FakeTrack('video')]);

  @override
  Stream<void> get networkChanges => network.stream;
}

class FakeSocket extends Fake implements WebSocketChannel {
  FakeSocket(this.uri);

  final Uri uri;
  final sent = <List<dynamic>>[];
  final _incoming = StreamController<dynamic>();
  bool closed = false;

  @override
  Future<void> get ready async {}
  @override
  Stream<dynamic> get stream => _incoming.stream;
  @override
  late final WebSocketSink sink = _FakeSink(this);

  void push(FakeAsync async, String event, [Json payload = const {}]) {
    _incoming.add(jsonEncode(['1', null, 'room:r1', event, payload]));
    async.flushMicrotasks();
  }

  List<Json> events(String name) => [
        for (final m in sent)
          if (m[3] == name) m[4] as Json,
      ];
}

class _FakeSink extends Fake implements WebSocketSink {
  _FakeSink(this.socket);

  final FakeSocket socket;

  @override
  void add(dynamic data) => socket.sent.add(jsonDecode(data as String) as List<dynamic>);

  @override
  Future<void> close([int? closeCode, String? closeReason]) async {
    socket.closed = true;
    await socket._incoming.close();
  }
}

class FakeConnection extends Fake implements RTCPeerConnection {
  @override
  RTCPeerConnectionState? connectionState;
  @override
  RTCIceConnectionState? iceConnectionState;
  @override
  void Function(RTCPeerConnectionState state)? onConnectionState;
  @override
  void Function(RTCIceConnectionState state)? onIceConnectionState;
  @override
  void Function(RTCIceCandidate candidate)? onIceCandidate;
  @override
  void Function(RTCTrackEvent event)? onTrack;

  final lines = <FakeTransceiver>[];
  final candidates = <RTCIceCandidate>[];
  FakeChannel? channel;
  RTCSignalingState signaling = RTCSignalingState.RTCSignalingStateStable;
  RTCSessionDescription? local;
  int offers = 0;
  int iceRestarts = 0;
  bool closed = false;

  @override
  Future<RTCDataChannel> createDataChannel(String label, RTCDataChannelInit init) async => channel = FakeChannel(label);

  @override
  Future<RTCRtpTransceiver> addTransceiver({
    MediaStreamTrack? track,
    RTCRtpMediaType? kind,
    RTCRtpTransceiverInit? init,
  }) async {
    final transceiver = FakeTransceiver(FakeSender(track), init);
    lines.add(transceiver);
    return transceiver;
  }

  @override
  Future<RTCRtpSender> addTrack(MediaStreamTrack track, [MediaStream? stream]) async =>
      (await addTransceiver(track: track)).sender;

  @override
  Future<List<RTCRtpTransceiver>> getTransceivers() async => lines;
  @override
  Future<List<RTCRtpSender>> getSenders() async => [for (final t in lines) t.sender];

  @override
  Future<RTCSessionDescription> createOffer([Json constraints = const {}]) async =>
      RTCSessionDescription('offer-${++offers}', 'offer');
  @override
  Future<RTCSessionDescription> createAnswer([Json constraints = const {}]) async =>
      RTCSessionDescription('answer', 'answer');

  @override
  Future<void> setLocalDescription(RTCSessionDescription d) async {
    local = d;
    signaling = d.type == 'offer'
        ? RTCSignalingState.RTCSignalingStateHaveLocalOffer
        : RTCSignalingState.RTCSignalingStateStable;
    for (final (i, t) in lines.indexed) {
      t.mid = '${i + 1}';
    }
  }

  @override
  Future<void> setRemoteDescription(RTCSessionDescription d) async {
    signaling = d.type == 'offer'
        ? RTCSignalingState.RTCSignalingStateHaveRemoteOffer
        : RTCSignalingState.RTCSignalingStateStable;
  }

  @override
  Future<RTCSessionDescription?> getLocalDescription() async => local;
  @override
  Future<RTCSignalingState?> getSignalingState() async => signaling;
  List<StatsReport> stats = [];
  @override
  Future<List<StatsReport>> getStats([MediaStreamTrack? track]) async => stats;
  @override
  Future<void> addCandidate(RTCIceCandidate candidate) async => candidates.add(candidate);
  @override
  Future<void> restartIce() async => iceRestarts++;
  @override
  Future<void> close() async => closed = true;
  @override
  Future<void> dispose() async {}

  void become(FakeAsync async, RTCPeerConnectionState state) {
    connectionState = state;
    onConnectionState?.call(state);
    async.flushMicrotasks();
  }

  void ice(FakeAsync async, RTCIceConnectionState state) {
    iceConnectionState = state;
    onIceConnectionState?.call(state);
    async.flushMicrotasks();
  }

  MediaStreamTrack receive(String mid) {
    final track = FakeTrack('video');
    onTrack?.call(RTCTrackEvent(
      track: track,
      streams: [
        FakeStream([track]),
      ],
      transceiver: FakeTransceiver(FakeSender(null), null)..mid = mid,
    ));
    return track;
  }
}

class FakeTransceiver extends Fake implements RTCRtpTransceiver {
  FakeTransceiver(this.sender, this.init);

  @override
  final FakeSender sender;
  final RTCRtpTransceiverInit? init;
  @override
  String mid = '';
}

class FakeSender extends Fake implements RTCRtpSender {
  FakeSender(this.track);

  @override
  MediaStreamTrack? track;
  @override
  RTCRtpParameters parameters = RTCRtpParameters(encodings: [RTCRtpEncoding()]);

  @override
  Future<void> replaceTrack(MediaStreamTrack? next) async => track = next;
  @override
  Future<bool> setParameters(RTCRtpParameters next) async {
    parameters = next;
    return true;
  }
}

class FakeChannel extends Fake implements RTCDataChannel {
  FakeChannel(this.label);

  @override
  final String label;
  final sent = <String>[];
  @override
  RTCDataChannelState? state = RTCDataChannelState.RTCDataChannelOpen;
  @override
  void Function(RTCDataChannelMessage data)? onMessage;

  @override
  Future<void> send(RTCDataChannelMessage message) async => sent.add(message.text);
}

class FakeTrack extends Fake implements MediaStreamTrack {
  FakeTrack(this.kind);

  @override
  final String kind;
  @override
  bool enabled = true;
  @override
  void Function()? onEnded;
  bool stopped = false;

  @override
  Future<void> stop() async => stopped = true;
}

class FakeStream extends Fake implements MediaStream {
  FakeStream(this.tracks);

  final List<MediaStreamTrack> tracks;

  @override
  List<MediaStreamTrack> getTracks() => tracks;
  @override
  List<MediaStreamTrack> getAudioTracks() => tracks.where((t) => t.kind == 'audio').toList();
  @override
  List<MediaStreamTrack> getVideoTracks() => tracks.where((t) => t.kind == 'video').toList();
  @override
  Future<void> dispose() async {}
}
