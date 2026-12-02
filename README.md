# NATS Live Location Streaming — Flutter

> Real-time GPS streaming from a Flutter app to a NATS server over WebSocket, with a background service, offline queueing and automatic replay.

![Flutter](https://img.shields.io/badge/Flutter-02569B?logo=flutter&logoColor=white)
![Dart](https://img.shields.io/badge/Dart-0175C2?logo=dart&logoColor=white)
![NATS](https://img.shields.io/badge/NATS-27AAE1?logo=natsdotio&logoColor=white)
![Platform](https://img.shields.io/badge/platform-Android%20%7C%20iOS-lightgrey)

## Overview

This app connects to a [NATS](https://nats.io) server **directly from the mobile client** and publishes the device's live location to a configurable subject. It keeps streaming while the app is in the background, and when the network drops it stores location points locally and publishes them once the connection is back.

It is a working reference for the kind of field-tracking pipeline used in staff/nurse location monitoring: device → message broker → dashboard.

## Features

- **Direct NATS connection** over `ws://` / `wss://` using `dart_nats`, with connection status streamed to the UI
- **Publish / subscribe** to any subject — publish JSON location payloads, subscribe to see messages arrive in real time
- **Background location streaming** with `flutter_background_service` + a persistent notification
- **Configurable interval** (default 5 s) and server URL / topic, persisted in `SharedPreferences`
- **Offline-first**: points are queued in SQLite (`sqflite`) when offline and replayed in order on reconnect
- **Connectivity awareness** via `connectivity_plus`; timeouts and retries around connect and GPS reads
- Verbose, tagged logging (`[NatsService]`, `[BackgroundService]`) for debugging connection issues

## Architecture

```
lib/
├── main.dart                       # UI: connect, subscribe, start/stop streaming
└── services/
    ├── nats_service.dart           # Connect, status stream, pub/sub, publishJson
    ├── location_service.dart       # Geolocator wrapper, periodic position stream
    ├── background_service.dart     # Isolate that streams location while backgrounded
    ├── local_storage_service.dart  # SQLite queue for offline points
    └── network_service.dart        # Connectivity monitoring
```

```
GPS ──► LocationService ──► BackgroundService ──┬─► NatsService.publishJson(topic)
                                                └─► (offline) SQLite queue ──► replay on reconnect
```

## Payload

```json
{
  "latitude": 13.0827,
  "longitude": 80.2707,
  "altitude": 12.4,
  "speed": 0.0,
  "accuracy": 8.5,
  "heading": 0.0,
  "timestamp": "2026-03-09T10:15:30.000"
}
```

## Getting Started

```bash
git clone https://github.com/AnbuAnan/Nats_server_with_flutter.git
cd Nats_server_with_flutter
flutter pub get
flutter run
```

Run a local NATS server with WebSocket enabled:

```conf
# nats.conf
websocket {
  port: 8080
  no_tls: true   # use TLS + wss:// in production
}
```

```bash
nats-server -c nats.conf
```

Then in the app enter `ws://<your-machine-ip>:8080`, pick a topic (default `device.location`) and start streaming.

> On a physical device use your machine's LAN IP, on the Android emulator use `10.0.2.2`. Mobile clients must use the WebSocket port, not the native `nats://4222` port.

## Permissions

| Platform | Required |
|---|---|
| Android | `ACCESS_FINE_LOCATION`, `ACCESS_BACKGROUND_LOCATION`, `FOREGROUND_SERVICE_LOCATION`, `WAKE_LOCK`, `POST_NOTIFICATIONS`, `RECEIVE_BOOT_COMPLETED` |
| iOS | `NSLocationWhenInUseUsageDescription`, `NSLocationAlwaysAndWhenInUseUsageDescription`, Background Modes → Location updates |

## Tech Stack

`dart_nats` · `geolocator` · `flutter_background_service` · `flutter_local_notifications` · `sqflite` · `connectivity_plus` · `shared_preferences`

## Author

**Anand G** — Flutter Developer · [GitHub](https://github.com/AnbuAnan)
