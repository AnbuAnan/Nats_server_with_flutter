# Technology Stack & Domain Explanation

## Overview

This document explains all the technologies, protocols, and domains used in the NATS Location application.

---

## 1. NATS (Neural Autonomic Transport System)

### What is NATS?
NATS is a lightweight, high-performance messaging system designed for cloud-native applications, IoT messaging, and microservices architectures.

### Key Characteristics
| Feature | Description |
|---------|-------------|
| **Protocol** | Text-based, simple pub/sub |
| **Performance** | Millions of messages per second |
| **Latency** | Sub-millisecond |
| **Footprint** | ~10MB binary, minimal memory |
| **Patterns** | Publish/Subscribe, Request/Reply, Queue Groups |

### How NATS Works

```
┌─────────────┐          ┌─────────────┐          ┌─────────────┐
│  Publisher  │  ──────► │ NATS Server │  ──────► │ Subscriber  │
│  (Mobile)   │          │   (Broker)  │          │  (Backend)  │
└─────────────┘          └─────────────┘          └─────────────┘
      │                        │                        │
      │    publish(topic,      │     delivers to        │
      │    "location data")    │     all subscribers    │
      └────────────────────────┴────────────────────────┘
```

### NATS vs Other Messaging Systems

| Feature | NATS | MQTT | Kafka | RabbitMQ |
|---------|------|------|-------|----------|
| **Use Case** | Cloud-native, IoT | IoT, constrained devices | Event streaming | Enterprise messaging |
| **Persistence** | Optional (JetStream) | Broker-based | Log-based | Queue-based |
| **Protocol** | Text (simple) | Binary | Binary | AMQP (complex) |
| **QoS Levels** | At-most-once (core) | 0, 1, 2 | Exactly-once | Confirms |
| **Scalability** | Excellent | Good | Excellent | Good |
| **Complexity** | Very Low | Low | High | Medium |

### NATS in This App

```dart
// Package used
dependencies:
  dart_nats: ^0.6.5

// Connection
await _client.connect(
  Uri.parse('ws://192.168.1.100:8080'),
  retry: true,
  retryCount: 3,
);

// Publishing
await _client.pubString('device.location', jsonEncode(locationData));

// Subscribing
_subscription = _client.sub('device.location');
_subscription.stream.listen((message) {
  print(message.string);
});
```

### Topic Naming Convention
```
device.location       # Device location updates
device.{deviceId}.location  # Specific device
fleet.{fleetId}.vehicles    # Fleet tracking
```

---

## 2. WebSocket Protocol

### What is WebSocket?
WebSocket is a communication protocol providing full-duplex (bidirectional) communication channels over a single TCP connection.

### WebSocket vs HTTP

```
HTTP (Request-Response):
┌────────┐                    ┌────────┐
│ Client │ ───── Request ────►│ Server │
│        │ ◄──── Response ────│        │
└────────┘                    └────────┘
   (Connection closes after each request)

WebSocket (Persistent Bidirectional):
┌────────┐                    ┌────────┐
│ Client │ ◄════════════════► │ Server │
│        │    Persistent      │        │
│        │    Connection      │        │
└────────┘                    └────────┘
   (Connection stays open for continuous messaging)
```

### WebSocket Characteristics

| Aspect | Description |
|--------|-------------|
| **Protocol** | `ws://` (insecure) or `wss://` (TLS/SSL secure) |
| **Port** | Default 80 (ws) or 443 (wss), custom like 8080 |
| **Handshake** | HTTP Upgrade request |
| **Connection** | Persistent, full-duplex |
| **Overhead** | Very low after handshake (2-14 bytes per frame) |
| **Use Cases** | Real-time apps, chat, live data, gaming |

### WebSocket Handshake

```
1. Client Request:
   GET /nats HTTP/1.1
   Host: server.example.com
   Upgrade: websocket
   Connection: Upgrade
   Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==
   Sec-WebSocket-Version: 13

2. Server Response:
   HTTP/1.1 101 Switching Protocols
   Upgrade: websocket
   Connection: Upgrade
   Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=

3. Now bidirectional communication begins
```

### In This App

The app uses WebSocket to connect to NATS server (NATS supports WebSocket transport):

```dart
// WebSocket URL format
'ws://192.168.1.100:8080'   // Insecure WebSocket
'wss://server.com:443'      // Secure WebSocket (recommended)

// dart_nats internally uses WebSocket
await _client.connect(Uri.parse('ws://192.168.1.100:8080'));
```

### Why WebSocket for Mobile?
- Works through firewalls/proxies
- Browser and mobile compatible
- No need for native TCP sockets
- Handles connection persistence automatically

---

## 3. SQLite (Offline Storage)

### What is SQLite?
SQLite is a self-contained, serverless, zero-configuration SQL database engine.

### Characteristics

| Feature | Description |
|---------|-------------|
| **Type** | Embedded relational database |
| **Storage** | Single file on disk |
| **Server** | None (in-process library) |
| **Transactions** | ACID compliant |
| **Size** | ~500KB library |
| **Concurrency** | Multiple readers, single writer |

### Database Schema in App

```sql
CREATE TABLE pending_locations (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  topic TEXT NOT NULL,
  payload TEXT NOT NULL,        -- JSON string
  timestamp INTEGER NOT NULL,   -- Unix milliseconds
  retry_count INTEGER DEFAULT 0
);

-- Indexes (implicit via PRIMARY KEY)
-- Query pattern: SELECT ... ORDER BY timestamp ASC (FIFO)
```

### Usage in App

```dart
// Package
dependencies:
  sqflite: ^2.3.2
  path: ^1.9.0

// Initialize
final dbPath = await getDatabasesPath();
final path = join(dbPath, 'nats_location.db');
_database = await openDatabase(path, version: 1, onCreate: ...);

// Insert
await db.insert('pending_locations', {
  'topic': topic,
  'payload': jsonEncode(data),
  'timestamp': DateTime.now().millisecondsSinceEpoch,
});

// Query
final results = await db.query(
  'pending_locations',
  orderBy: 'timestamp ASC',
);

// Delete
await db.delete('pending_locations', where: 'id IN (?)', whereArgs: [ids]);
```

### Why SQLite?
- No server needed
- Survives app restarts
- ACID transactions ensure data integrity
- Efficient for queue-like operations
- Battle-tested reliability

---

## 4. Geolocator (GPS/Location)

### What is Geolocator?
Flutter plugin for accessing platform location services (GPS, network-based).

### Location Sources

```
┌─────────────────────────────────────────────────────────────┐
│                    LOCATION SOURCES                          │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐ │
│  │    GPS      │  │   Wi-Fi     │  │   Cell Towers       │ │
│  │  Satellite  │  │  Networks   │  │   Triangulation     │ │
│  │  ±2-10m     │  │  ±15-40m    │  │   ±100-300m         │ │
│  └─────────────┘  └─────────────┘  └─────────────────────┘ │
│         │                │                    │             │
│         └────────────────┼────────────────────┘             │
│                          ↓                                   │
│                ┌─────────────────┐                          │
│                │   Fused Location│                          │
│                │    Provider     │                          │
│                │  (Best estimate)│                          │
│                └─────────────────┘                          │
└─────────────────────────────────────────────────────────────┘
```

### Location Accuracy Levels

```dart
enum LocationAccuracy {
  lowest,       // ~500m, minimal battery
  low,          // ~100m, city block
  medium,       // ~50m, street level
  high,         // ~10m, GPS preferred
  best,         // ~1-5m, maximum precision
  bestForNavigation,  // Highest + optimized for movement
}
```

### Usage in App

```dart
// Package
dependencies:
  geolocator: ^10.1.0

// Check permissions
bool serviceEnabled = await Geolocator.isLocationServiceEnabled();
LocationPermission permission = await Geolocator.checkPermission();

// Request permission
permission = await Geolocator.requestPermission();

// Get position
final position = await Geolocator.getCurrentPosition(
  desiredAccuracy: LocationAccuracy.high,
);

// Position data
position.latitude    // 37.422160
position.longitude   // -122.084270
position.altitude    // 10.5 meters
position.speed       // 1.2 m/s
position.accuracy    // 5.0 meters
position.heading     // 180.0 degrees (compass)
position.timestamp   // DateTime
```

### Permission Levels

| Android | iOS | Description |
|---------|-----|-------------|
| `ACCESS_FINE_LOCATION` | `NSLocationWhenInUseUsageDescription` | Foreground only |
| `ACCESS_BACKGROUND_LOCATION` | `NSLocationAlwaysUsageDescription` | Background tracking |
| `ACCESS_COARSE_LOCATION` | - | Approximate location |

---

## 5. Background Service (flutter_background_service)

### What is it?
Flutter plugin to run Dart code in the background, even when the app is terminated.

### Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     ANDROID                                  │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  ┌──────────────────┐       ┌──────────────────────────┐   │
│  │   Main Isolate   │       │   Background Isolate     │   │
│  │   (UI Thread)    │◄─────►│   (Foreground Service)   │   │
│  │                  │ IPC   │                          │   │
│  │  - HomePage      │       │  - onStart() function    │   │
│  │  - NatsService   │       │  - Own NatsService       │   │
│  │  - NetworkSvc    │       │  - Own NetworkService    │   │
│  └──────────────────┘       │  - Own LocalStorage      │   │
│                             │                          │   │
│                             │  Runs as Android         │   │
│                             │  Foreground Service      │   │
│                             │  (persistent notification)│   │
│                             └──────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│                      iOS                                     │
├─────────────────────────────────────────────────────────────┤
│  Limited background execution:                               │
│  - Background fetch                                          │
│  - Location updates                                          │
│  - Audio/VoIP                                                │
│  (More restricted than Android)                              │
└─────────────────────────────────────────────────────────────┘
```

### Foreground Service Types (Android)

```dart
foregroundServiceTypes: [AndroidForegroundType.location]

// Available types:
// - location           (GPS tracking)
// - camera             (Camera access)
// - microphone         (Audio recording)
// - mediaPlayback      (Music/video)
// - phoneCall          (VoIP)
// - dataSync           (Data synchronization)
// - connectedDevice    (Bluetooth/USB)
```

### IPC (Inter-Process Communication)

```dart
// Background → Foreground
service.invoke('location_update', {'lat': 37.42, 'lng': -122.08});

// Foreground listens
FlutterBackgroundService().on('location_update').listen((event) {
  print(event);  // {'lat': 37.42, 'lng': -122.08}
});

// Foreground → Background
FlutterBackgroundService().invoke('stop');
FlutterBackgroundService().invoke('sync_now');

// Background handles
service.on('stop').listen((event) {
  service.stopSelf();
});
```

---

## 6. Connectivity Plus (Network Monitoring)

### What is it?
Flutter plugin to detect network connectivity changes.

### Connectivity States

```dart
enum ConnectivityResult {
  wifi,        // Connected to WiFi
  mobile,      // Connected to cellular
  ethernet,    // Connected via Ethernet
  vpn,         // Connected via VPN
  bluetooth,   // Connected via Bluetooth
  other,       // Other connection type
  none,        // No connection
}
```

### Usage in App

```dart
// Package
dependencies:
  connectivity_plus: ^6.0.3

// Check current status
List<ConnectivityResult> results = await Connectivity().checkConnectivity();

// Listen for changes
Connectivity().onConnectivityChanged.listen((List<ConnectivityResult> results) {
  bool isOnline = results.isNotEmpty &&
      !results.every((r) => r == ConnectivityResult.none);
  print('Online: $isOnline');
});
```

### Event Flow

```
WiFi Connected
     ↓
connectivity_plus detects [ConnectivityResult.wifi]
     ↓
NetworkService._updateStatus()
     ↓
_isConnected = true
     ↓
statusStream.add(true)
     ↓
Background service reconnects NATS
     ↓
Pending data synced
```

---

## 7. SharedPreferences (Settings Storage)

### What is it?
Plugin for reading/writing simple key-value pairs to persistent storage.

### Storage Location

| Platform | Location |
|----------|----------|
| Android | SharedPreferences (XML file) |
| iOS | NSUserDefaults (plist file) |
| Web | LocalStorage |

### Usage in App

```dart
// Package
dependencies:
  shared_preferences: ^2.2.2

// Write
final prefs = await SharedPreferences.getInstance();
await prefs.setString('nats_server_url', 'ws://192.168.1.100:8080');
await prefs.setString('nats_pub_topic', 'device.location');
await prefs.setInt('location_interval', 5);

// Read
final serverUrl = prefs.getString('nats_server_url') ?? '';
final interval = prefs.getInt('location_interval') ?? 5;

// Remove
await prefs.remove('nats_sub_topic');
```

### Stored Settings

| Key | Type | Example | Purpose |
|-----|------|---------|---------|
| `nats_server_url` | String | `ws://192.168.1.100:8080` | NATS server address |
| `nats_pub_topic` | String | `device.location` | Topic to publish to |
| `nats_sub_topic` | String | `device.location` | Topic to subscribe to |
| `location_interval` | int | `5` | Seconds between updates |

---

## 8. Local Notifications

### What is it?
Plugin to display local notifications from the app.

### Usage in App

Used for Android foreground service notification:

```dart
// Package
dependencies:
  flutter_local_notifications: ^17.2.1

// Setup notification channel
const AndroidNotificationChannel channel = AndroidNotificationChannel(
  'location_tracking',
  'Location Tracking',
  description: 'Used for location tracking in background',
  importance: Importance.low,  // No sound/vibration
);

// Update notification content
service.setForegroundNotificationInfo(
  title: 'NATS Location',
  content: '37.4221, -122.0842 - Connected',
);
```

### Notification Appearance

```
┌──────────────────────────────────────┐
│ 📍 NATS Location                     │
│    37.4221, -122.0842 - Connected    │
└──────────────────────────────────────┘

Or when offline:

┌──────────────────────────────────────┐
│ 📍 NATS Location                     │
│    37.4221, -122.0842 - Offline (5)  │
└──────────────────────────────────────┘
```

---

## Complete Technology Flow

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          NATS LOCATION APP                                   │
│                                                                              │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │                        FOREGROUND (UI)                                 │ │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  │ │
│  │  │  Flutter    │  │ NatsService │  │NetworkSvc   │  │LocalStorage │  │ │
│  │  │  Widgets    │  │ (UI conn)   │  │(monitoring) │  │  (pending)  │  │ │
│  │  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  │ │
│  │         │                │                │                │         │ │
│  │         └────────────────┴────────────────┴────────────────┘         │ │
│  │                                   ↑                                   │ │
│  │                                   │ IPC Events                        │ │
│  │                                   ↓                                   │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                              │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │                    BACKGROUND SERVICE (Isolate)                        │ │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  │ │
│  │  │  Geolocator │  │ NatsService │  │NetworkSvc   │  │LocalStorage │  │ │
│  │  │  (GPS)      │  │ (pub/sub)   │  │(detect)     │  │  (queue)    │  │ │
│  │  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  │ │
│  │         │                │                │                │         │ │
│  │         ↓                ↓                ↓                ↓         │ │
│  │    Get Position    WebSocket ←───── connectivity_plus ────→ SQLite   │ │
│  │         │                │                                  │         │ │
│  │         └───────────┬────┴──────────────────────────────────┘         │ │
│  │                     ↓                                                 │ │
│  │         ┌───────────────────────┐                                    │ │
│  │         │    Decision Logic     │                                    │ │
│  │         │ Online? → Publish     │                                    │ │
│  │         │ Offline? → Store      │                                    │ │
│  │         │ Reconnect? → Sync     │                                    │ │
│  │         └───────────────────────┘                                    │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                   │                                         │
│                                   │ WebSocket                               │
│                                   ↓                                         │
│                    ┌─────────────────────────────┐                         │
│                    │       NATS SERVER           │                         │
│                    │   ws://192.168.1.100:8080   │                         │
│                    │                             │                         │
│                    │  Topics:                    │                         │
│                    │  - device.location          │                         │
│                    │  - test.loc                 │                         │
│                    └─────────────────────────────┘                         │
│                                   │                                         │
│                                   ↓                                         │
│                    ┌─────────────────────────────┐                         │
│                    │    SUBSCRIBERS (Backend)    │                         │
│                    │   - Analytics service       │                         │
│                    │   - Mapping service         │                         │
│                    │   - Alert service           │                         │
│                    └─────────────────────────────┘                         │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Protocol Summary

| Layer | Technology | Protocol | Purpose |
|-------|------------|----------|---------|
| Application | Flutter/Dart | - | UI & business logic |
| Messaging | NATS | NATS Protocol | Pub/Sub messaging |
| Transport | WebSocket | ws:// / wss:// | Bidirectional connection |
| Network | TCP/IP | TCP | Reliable delivery |
| Storage | SQLite | SQL | Offline queue |
| Location | Geolocator | Platform APIs | GPS coordinates |
| Persistence | SharedPreferences | Key-Value | Settings storage |

---

## Why These Technologies?

| Technology | Why Chosen |
|------------|------------|
| **NATS** | Lightweight, fast, perfect for IoT/real-time data |
| **WebSocket** | Works on mobile, persistent connection, low overhead |
| **SQLite** | Reliable offline storage, survives app restarts |
| **Geolocator** | Cross-platform, comprehensive location API |
| **Background Service** | Continuous tracking even when app killed |
| **Connectivity Plus** | Reliable network change detection |
| **SharedPreferences** | Simple settings persistence |

---

## Deployment Considerations

### NATS Server Setup
```bash
# Using Docker
docker run -p 4222:4222 -p 8080:8080 nats -js --port 4222 --http_port 8080

# With WebSocket enabled (for mobile clients)
nats-server -c nats.conf

# nats.conf
websocket {
  port: 8080
  no_tls: true  # Use tls for production
}
```

### Mobile Permissions (Android)
```xml
<!-- AndroidManifest.xml -->
<uses-permission android:name="android.permission.ACCESS_FINE_LOCATION" />
<uses-permission android:name="android.permission.ACCESS_BACKGROUND_LOCATION" />
<uses-permission android:name="android.permission.FOREGROUND_SERVICE" />
<uses-permission android:name="android.permission.FOREGROUND_SERVICE_LOCATION" />
<uses-permission android:name="android.permission.INTERNET" />
<uses-permission android:name="android.permission.ACCESS_NETWORK_STATE" />
```

### Mobile Permissions (iOS)
```xml
<!-- Info.plist -->
<key>NSLocationWhenInUseUsageDescription</key>
<string>App needs location for tracking</string>
<key>NSLocationAlwaysAndWhenInUseUsageDescription</key>
<string>App needs background location for continuous tracking</string>
<key>UIBackgroundModes</key>
<array>
  <string>location</string>
  <string>fetch</string>
</array>
```