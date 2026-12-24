# FomaRTC — SDK Flutter

[![CI](https://github.com/fomartc/fomartc-flutter/actions/workflows/ci.yml/badge.svg)](https://github.com/fomartc/fomartc-flutter/actions/workflows/ci.yml)

Appels audio et vidéo dans une application Flutter, à deux ou en groupe, avec partage d'écran et messages. Conçu pour les réseaux mobiles instables : reconnexion automatique, vidéo adaptée au débit, son préservé en dernier recours.

- Repose sur [flutter_webrtc](https://pub.dev/packages/flutter_webrtc).
- Licence MIT.

## Installation

```yaml
dependencies:
  fomartc:
    git: https://github.com/fomartc/fomartc-flutter.git
  flutter_webrtc: ^1.6.3 # pour afficher la vidéo (RTCVideoView)
```

### Android

`minSdkVersion` 23 au moins, et dans `AndroidManifest.xml` :

```xml
<uses-permission android:name="android.permission.INTERNET" />
<uses-permission android:name="android.permission.CAMERA" />
<uses-permission android:name="android.permission.RECORD_AUDIO" />
<uses-permission android:name="android.permission.MODIFY_AUDIO_SETTINGS" />
<uses-permission android:name="android.permission.ACCESS_NETWORK_STATE" />
<uses-permission android:name="android.permission.CHANGE_NETWORK_STATE" />
```

### iOS

Dans `Info.plist`, `NSCameraUsageDescription` et `NSMicrophoneUsageDescription`.

## Principe

1. **Votre serveur** demande un accès au salon avec la clé API du projet : `POST /api/rooms/:roomId/join`.
2. Il transmet la réponse à l'application.
3. Le SDK se connecte avec cette réponse, lue par `JoinRoomSession.fromJson`.

> [!IMPORTANT]
> Ne livrez jamais la clé API dans une application : elle donne accès à tout le projet. `joinRoomSession` appelle l'API directement et ne sert qu'aux essais.

`session.isGroup` indique le type de salon : `FomaRtcGroupClient` pour un appel de groupe, sinon `FomaRtcClient` pour un appel direct à deux.

## Appel de groupe

```dart
import 'package:fomartc/fomartc.dart';

// `getSession` appelle VOTRE serveur, qui appelle l'API FomaRTC.
final session = await getSession('reunion-42');

final call = FomaRtcGroupClient(GroupConfig(
  signalingUrl: 'wss://rtc.example.com/socket/websocket',
  roomId: 'reunion-42',
  participantId: session.participantId,
  token: session.signalingToken,
  iceServers: session.iceServers,
  media: session.media,
  refreshSession: () => getSession('reunion-42'),
  onTrackAdded: (track) async {
    if (!track.isVideo) return; // le son est joué automatiquement
    final renderer = RTCVideoRenderer();
    await renderer.initialize();
    await renderer.setSrcObject(stream: track.stream, trackId: track.track.id);
    setState(() => renderers[track.id] = renderer);
  },
  onTrackRemoved: (track) {
    final renderer = renderers.remove(track.id);
    setState(() {});
    renderer?.dispose();
  },
  onError: (error) => debugPrint('${error.reason} ${error.detail ?? ''}'),
));

await call.start();
```

Passez toujours `trackId` à `setSrcObject` : sans lui, l'écran partagé et la caméra d'un même participant peuvent être confondus.

`refreshSession` est fortement conseillé : le jeton et les identifiants TURN expirent, et une reconnexion tardive échouerait sans lui. Il doit renvoyer un jeton pour le **même** participant.

### Méthodes

| Méthode | Effet |
| --- | --- |
| `start()` | Demande micro et caméra, puis rejoint le salon |
| `hangup()` | Quitte l'appel et libère micro et caméra |
| `setMuted(source, muted)` | Coupe ou rétablit une `TrackSource` : `microphone`, `camera`, `screen`, `screenAudio` |
| `startScreenShare()` / `stopScreenShare()` | Partage l'écran **en plus** de la caméra |
| `setTrackQuality(trackId, quality)` | Plafonne une vidéo reçue : `off`, `low`, `medium`, `high`. Utile pour les vignettes |
| `sendMessage(topic, data, to: id)` | Message à tous, ou à un seul participant. `false` si la connexion n'est pas prête |

Messages : 16 Kio au plus, 50 par seconde. Ils ne sont pas conservés : un participant absent ou trop lent peut en manquer.

Avec `publish: false`, on assiste à l'appel sans micro ni caméra.

### Événements

| Rappel | Quand |
| --- | --- |
| `onStateChange` | `connecting`, `connected`, `reconnecting`, `disconnected` |
| `onParticipantJoined` / `onParticipantLeft` | Arrivée ou départ |
| `onTrackAdded` / `onTrackRemoved` / `onTrackMuted` | Une piste reçue apparaît, disparaît, est coupée ou rétablie |
| `onTrackQuality` | Le serveur a changé la qualité reçue ; `paused` = vidéo coupée, son gardé |
| `onActiveSpeakers` | Liste de ceux qui parlent, du plus fort au moins fort |
| `onMessage` | `from`, `topic`, `data` |
| `onScreenShareStopped` | Partage d'écran terminé |
| `onError` | `FomaRtcException` avec un code stable `reason` (ci-dessous) |

Après une coupure, les pistes reçues sont retirées puis ajoutées de nouveau : gérez l'affichage dans `onTrackAdded` et `onTrackRemoved`, sans garder de référence ailleurs.

### Codes d'erreur

| `reason` | Sens | Suite |
| --- | --- | --- |
| `sfu_unavailable`, `timeout`, `internal_error`, `not_joined` | Serveur média injoignable ou session perdue | Reconnexion automatique |
| `client_error` | Négociation échouée dans l'application | Reconnexion automatique |
| `media_forbidden` | Média non autorisé par le projet ou la licence (détail : la source) | L'appel continue sans ce média |
| `too_many_requests`, `message_too_large`, `invalid_message`, `invalid_request` | Message refusé | L'appel continue |
| `room_full`, `sfu_full` | Plus de place | Appel terminé |
| `wrong_mode` | Salon d'appel direct : utilisez `FomaRtcClient` | Appel terminé |
| `replaced` | Le même participant s'est connecté ailleurs | Appel terminé |
| Autre, ex. `token_not_valid_for_room` | Accès au salon refusé | Appel terminé |

### Partage d'écran sur mobile

- **Android** : un service de premier plan de type `mediaProjection` doit tourner avant `startScreenShare()`. C'est à l'application de le démarrer et de déclarer les permissions `FOREGROUND_SERVICE` et `FOREGROUND_SERVICE_MEDIA_PROJECTION`.
- **iOS** : le partage de tout l'écran demande une extension de diffusion (Broadcast Upload Extension) ; passez alors `constraints: {'video': {'deviceId': 'broadcast'}}`.
- Prévoyez un bouton qui appelle `stopScreenShare()` : l'arrêt depuis le système n'est pas toujours signalé à l'application.

## Appel direct à deux

Le média passe directement entre les deux appareils, ou par le relais TURN si besoin.

```dart
final call = FomaRtcClient(FomaRtcConfig(
  signalingUrl: 'wss://rtc.example.com/socket/websocket',
  roomId: 'appel-7',
  participantId: session.participantId,
  token: session.signalingToken,
  iceServers: session.iceServers,
  media: session.media,
  refreshSession: () => getSession('appel-7'),
  onLocalStream: (stream) => localRenderer.srcObject = stream,
  onRemoteStream: (stream) => remoteRenderer.srcObject = stream,
  onRemoteVideoPaused: (paused) => setState(() => remotePaused = paused),
  onPeerLeft: (_) => remoteRenderer.srcObject = null,
));

await call.start();
```

`onNetworkQuality` donne toutes les 2 secondes le débit, les pertes et le niveau vidéo (`good`, `reduced`, `low`, `audioOnly`). `setNetworkProfile(NetworkProfile.low)` active l'économie de données pendant l'appel.

Le choix du haut-parleur reste à l'application : `Helper.setSpeakerphoneOn(true)` de flutter_webrtc.

## Développement

```bash
flutter pub get
flutter analyze
flutter test
```

Les tests simulent le réseau et WebRTC : ils ne remplacent pas un essai sur de vrais téléphones.

## Licence

[MIT](LICENSE)
