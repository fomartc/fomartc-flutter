# FomaRTC Flutter SDK

[![CI](https://github.com/fomartc/fomartc-flutter/actions/workflows/ci.yml/badge.svg)](https://github.com/fomartc/fomartc-flutter/actions/workflows/ci.yml)

One-to-one and group audio and video calls in a Flutter app, with screen sharing and messages. Built for unstable mobile networks: automatic reconnection, video adapted to the available bitrate, audio kept as a last resort.

- Built on [flutter_webrtc](https://pub.dev/packages/flutter_webrtc).
- MIT license.

## Installation

```yaml
dependencies:
  fomartc:
    git: https://github.com/fomartc/fomartc-flutter.git
  flutter_webrtc: ^1.6.3 # to display video (RTCVideoView)
```

### Android

`minSdkVersion` 23 or higher, and in `AndroidManifest.xml`:

```xml
<uses-permission android:name="android.permission.INTERNET" />
<uses-permission android:name="android.permission.CAMERA" />
<uses-permission android:name="android.permission.RECORD_AUDIO" />
<uses-permission android:name="android.permission.MODIFY_AUDIO_SETTINGS" />
<uses-permission android:name="android.permission.ACCESS_NETWORK_STATE" />
<uses-permission android:name="android.permission.CHANGE_NETWORK_STATE" />
```

### iOS

In `Info.plist`, add `NSCameraUsageDescription` and `NSMicrophoneUsageDescription`.

## How it works

1. **Your server** requests access to the room with the project's API key: `POST /api/rooms/:roomId/join`.
2. It passes the response to the app.
3. The SDK connects with that response, parsed by `JoinRoomSession.fromJson`.

> [!IMPORTANT]
> Never ship the API key in an app: it gives access to the whole project. `joinRoomSession` calls the API directly and is meant for testing only.

| Setting | Value | Local server |
| --- | --- | --- |
| `apiBaseUrl` (`joinRoomSession`) | `https://<host>/api` | `http://localhost:8080/api` |
| `signalingUrl` | `wss://<host>/socket/websocket` | `ws://localhost:8080/socket/websocket` |

The `/api` prefix is required: without it, `joinRoomSession` fails with `join_failed` (HTTP 404). On the Android emulator, replace `localhost` with `10.0.2.2`.

`session.isGroup` gives the room type: `FomaRtcGroupClient` for a group call, otherwise `FomaRtcClient` for a direct one-to-one call.

## Group call

```dart
import 'package:fomartc/fomartc.dart';

// `getSession` calls YOUR server, which calls the FomaRTC API.
final session = await getSession('meeting-42');

final call = FomaRtcGroupClient(GroupConfig(
  signalingUrl: 'wss://rtc.example.com/socket/websocket',
  roomId: 'meeting-42',
  participantId: session.participantId,
  token: session.signalingToken,
  iceServers: session.iceServers,
  media: session.media,
  refreshSession: () => getSession('meeting-42'),
  onTrackAdded: (track) async {
    if (!track.isVideo) return; // audio plays automatically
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

Always pass `trackId` to `setSrcObject`: without it, a participant's shared screen and camera can be mixed up.

`refreshSession` is strongly recommended: the token and TURN credentials expire, and a late reconnection would fail without it. It must return a token for the **same** participant.

### Methods

| Method | Effect |
| --- | --- |
| `start()` | Asks for microphone and camera, then joins the room |
| `hangup()` | Leaves the call and releases microphone and camera |
| `setMuted(source, muted)` | Mutes or unmutes a `TrackSource`: `microphone`, `camera`, `screen`, `screenAudio` |
| `startScreenShare()` / `stopScreenShare()` | Shares the screen **in addition to** the camera |
| `setTrackQuality(trackId, quality)` | Caps a received video: `off`, `low`, `medium`, `high`. Useful for thumbnails |
| `sendMessage(topic, data, to: id)` | Sends a message to everyone, or to one participant. `false` if the connection is not ready |

Messages: 16 KiB at most, 50 per second. They are not stored: a participant who is away or too slow can miss some.

With `publish: false`, you attend the call without microphone or camera.

### Events

| Callback | When |
| --- | --- |
| `onStateChange` | `connecting`, `connected`, `reconnecting`, `disconnected` |
| `onParticipantJoined` / `onParticipantLeft` | Someone joins or leaves |
| `onTrackAdded` / `onTrackRemoved` / `onTrackMuted` | A received track appears, disappears, is muted or unmuted |
| `onTrackQuality` | The server changed the received quality; `paused` = video off, audio kept |
| `onActiveSpeakers` | List of who is speaking, loudest first |
| `onMessage` | `from`, `topic`, `data` |
| `onScreenShareStopped` | Screen sharing ended |
| `onError` | `FomaRtcException` with a stable `reason` code (below) |

After an outage, received tracks are removed and then added again: handle the display in `onTrackAdded` and `onTrackRemoved`, and keep no reference elsewhere.

### Error codes

| `reason` | Meaning | What happens |
| --- | --- | --- |
| `sfu_unavailable`, `timeout`, `internal_error`, `not_joined` | Media server unreachable or session lost | Automatic reconnection |
| `client_error` | Negotiation failed in the app | Automatic reconnection |
| `media_forbidden` | Media not allowed by the project or the license (detail: the source) | The call goes on without that media |
| `too_many_requests`, `message_too_large`, `invalid_message`, `invalid_request` | Message rejected | The call goes on |
| `room_full`, `sfu_full` | No room left | Call ended |
| `wrong_mode` | Direct call room: use `FomaRtcClient` | Call ended |
| `replaced` | The same participant connected elsewhere | Call ended |
| Other, e.g. `token_not_valid_for_room` | Room access denied | Call ended |

### Screen sharing on mobile

- **Android**: a foreground service of type `mediaProjection` must be running before `startScreenShare()`. The app must start it and declare the `FOREGROUND_SERVICE` and `FOREGROUND_SERVICE_MEDIA_PROJECTION` permissions.
- **iOS**: sharing the whole screen requires a Broadcast Upload Extension; in that case, pass `constraints: {'video': {'deviceId': 'broadcast'}}`.
- Provide a button that calls `stopScreenShare()`: the app is not always told when sharing is stopped from the system.

## Direct one-to-one call

Media flows directly between the two devices, or through the TURN relay if needed.

```dart
final call = FomaRtcClient(FomaRtcConfig(
  signalingUrl: 'wss://rtc.example.com/socket/websocket',
  roomId: 'call-7',
  participantId: session.participantId,
  token: session.signalingToken,
  iceServers: session.iceServers,
  media: session.media,
  refreshSession: () => getSession('call-7'),
  onLocalStream: (stream) => localRenderer.srcObject = stream,
  onRemoteStream: (stream) => remoteRenderer.srcObject = stream,
  onRemoteVideoPaused: (paused) => setState(() => remotePaused = paused),
  onPeerLeft: (_) => remoteRenderer.srcObject = null,
));

await call.start();
```

Every 2 seconds, `onNetworkQuality` reports the bitrate, the loss and the video level (`good`, `reduced`, `low`, `audioOnly`). `setNetworkProfile(NetworkProfile.low)` turns on data saving during the call.

Speaker selection is up to the app: use `Helper.setSpeakerphoneOn(true)` from flutter_webrtc.

## Development

```bash
flutter pub get
flutter analyze
flutter test
```

The tests simulate the network and WebRTC: they do not replace a trial on real phones.

## License

[MIT](LICENSE)
