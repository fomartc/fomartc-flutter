import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:flutter_webrtc/flutter_webrtc.dart' as webrtc;
import 'package:web_socket_channel/web_socket_channel.dart';

/// System access, replaced in tests.
class RtcPlatform {
  const RtcPlatform();

  WebSocketChannel connectSocket(Uri uri) => WebSocketChannel.connect(uri);

  Future<webrtc.RTCPeerConnection> createPeerConnection(List<Map<String, dynamic>> iceServers) =>
      webrtc.createPeerConnection({'iceServers': iceServers, 'sdpSemantics': 'unified-plan'});

  Future<webrtc.MediaStream> getUserMedia(Map<String, dynamic> constraints) =>
      webrtc.navigator.mediaDevices.getUserMedia(constraints);

  Future<webrtc.MediaStream> getDisplayMedia(Map<String, dynamic> constraints) =>
      webrtc.navigator.mediaDevices.getDisplayMedia(constraints);

  /// Emits on every interface change (Wi-Fi ↔ cellular) or when the network comes back.
  Stream<void> get networkChanges async* {
    final connectivity = Connectivity();
    var previous = (await connectivity.checkConnectivity()).toSet();
    await for (final result in connectivity.onConnectivityChanged) {
      final current = result.toSet();
      final changed = current.length != previous.length || !current.containsAll(previous);
      previous = current;
      if (changed && !current.contains(ConnectivityResult.none)) yield null;
    }
  }
}

/// Empty constraints: without them, the plugin adds receiving lines to the offer.
const noConstraints = <String, dynamic>{'mandatory': <String, dynamic>{}, 'optional': <dynamic>[]};

Map<String, dynamic> captureConstraints({required bool audio, required bool video, required bool low}) => {
      'audio': audio ? {'echoCancellation': true, 'noiseSuppression': true, 'autoGainControl': true} : false,
      'video': video
          ? {
              'facingMode': 'user',
              'width': {'ideal': low ? 320 : 640},
              'height': {'ideal': low ? 240 : 360},
              'frameRate': {'ideal': low ? 15 : 24, 'max': low ? 15 : 30},
            }
          : false,
    };

/// Releases a connection; an error here matters to no one.
Future<void> disposeConnection(webrtc.RTCPeerConnection pc) async {
  try {
    await pc.close();
    await pc.dispose();
  } catch (_) {}
}

/// Turns off the camera, the microphone or the screen capture.
Future<void> disposeStream(webrtc.MediaStream stream) async {
  try {
    for (final track in stream.getTracks()) {
      track.onEnded = null;
      await track.stop();
    }
    await stream.dispose();
  } catch (_) {}
}
