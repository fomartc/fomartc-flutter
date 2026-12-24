import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:flutter_webrtc/flutter_webrtc.dart' as webrtc;
import 'package:web_socket_channel/web_socket_channel.dart';

/// Accès au système, remplacé dans les tests.
class RtcPlatform {
  const RtcPlatform();

  WebSocketChannel connectSocket(Uri uri) => WebSocketChannel.connect(uri);

  Future<webrtc.RTCPeerConnection> createPeerConnection(List<Map<String, dynamic>> iceServers) =>
      webrtc.createPeerConnection({'iceServers': iceServers, 'sdpSemantics': 'unified-plan'});

  Future<webrtc.MediaStream> getUserMedia(Map<String, dynamic> constraints) =>
      webrtc.navigator.mediaDevices.getUserMedia(constraints);

  Future<webrtc.MediaStream> getDisplayMedia(Map<String, dynamic> constraints) =>
      webrtc.navigator.mediaDevices.getDisplayMedia(constraints);

  /// Émet à chaque changement d'interface (Wi-Fi ↔ cellulaire) ou retour du réseau.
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

/// Contraintes vides : sans elles, le plugin ajoute des lignes de réception à l'offre.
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

/// Libère une connexion ; une erreur ici n'intéresse personne.
Future<void> disposeConnection(webrtc.RTCPeerConnection pc) async {
  try {
    await pc.close();
    await pc.dispose();
  } catch (_) {}
}

/// Éteint la caméra, le micro ou la capture d'écran.
Future<void> disposeStream(webrtc.MediaStream stream) async {
  try {
    for (final track in stream.getTracks()) {
      track.onEnded = null;
      await track.stop();
    }
    await stream.dispose();
  } catch (_) {}
}
