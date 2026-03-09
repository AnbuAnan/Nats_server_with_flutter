# NATS Location - Complete Code Explanation

## Project Overview

**NATS Location** is a Flutter mobile application that streams device GPS location data to a NATS messaging server in real-time. The app features offline-first architecture, background execution, and automatic sync capabilities.

---

## Project Structure

```
lib/
├── main.dart                          # App entry point & UI
└── services/
    ├── background_service.dart        # Background execution & orchestration
    ├── nats_service.dart              # NATS messaging client
    ├── network_service.dart           # Connectivity monitoring
    ├── local_storage_service.dart     # SQLite offline storage
    └── location_service.dart          # GPS location capture (foreground)
```

---

## File-by-File Explanation

---

## 1. main.dart (Lines: 755)

### Purpose
Main application entry point containing the UI and foreground service coordination.

### Key Components

#### App Initialization (Lines 13-20)
```dart
void main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await BackgroundService.initialize();
  runApp(const NatsLocationApp());
}
```
- Ensures Flutter bindings are ready
- Initializes background service configuration
- Launches the app

#### State Variables (Lines 57-65)
```dart
String _natsStatus = 'disconnected';
bool _isConnected = false;
bool _isStreaming = false;
bool _isNetworkOnline = true;
bool _isSubscribed = false;
int _pendingCount = 0;
Map<String, dynamic>? _currentPosition;
final List<String> _messages = [];
```
- Tracks connection states, streaming status, and UI data

#### Service Initialization (Lines 84-139)
```dart
Future<void> _initializeServices() async {
  await _networkService.initialize();

  // Network status listener
  _networkStatusSub = _networkService.statusStream.listen((isOnline) {
    setState(() => _isNetworkOnline = isOnline);
    if (isOnline && !_isConnected) {
      _connectNats();
    }
  });

  // NATS status listener with subscription reset
  _natsStatusSub = _natsService.statusStream.listen((status) async {
    setState(() {
      _natsStatus = status;
      _isConnected = status == 'connected';
    });

    // Reset subscription state when NATS disconnects
    if (status != 'connected') {
      setState(() {
        _isSubscribed = false;
        _subscribedTopic = null;
      });
    }

    // Auto-restore subscription when NATS connects
    if (status == 'connected' && !_isSubscribed) {
      await _restoreSubscription();
    }
  });

  // Connect on app start if network available
  if (_networkService.isConnected && !_isConnected) {
    _connectNats();
  }
}
```

**Key Features:**
- Initializes network monitoring
- Sets up reactive listeners for network and NATS status
- Auto-connects to NATS when network is available
- Auto-restores subscriptions after reconnection

#### Background Service Listeners (Lines 141-168)
```dart
void _setupBackgroundServiceListeners() {
  final service = FlutterBackgroundService();

  // Location updates from background
  _bgLocationSub = service.on('location_update').listen((event) {
    if (event != null) {
      setState(() => _currentPosition = event);
    }
  });

  // NATS status from background
  _bgNatsStatusSub = service.on('nats_status').listen((event) {...});

  // Pending count updates
  _bgPendingCountSub = service.on('pending_count').listen((event) {...});
}
```

**Communication Pattern:**
- Background service sends events via `service.invoke()`
- Foreground listens via `service.on('event_name')`

#### Location Permission Check (Lines 277-306)
```dart
Future<bool> _checkLocationPermission() async {
  bool serviceEnabled = await Geolocator.isLocationServiceEnabled();
  LocationPermission permission = await Geolocator.checkPermission();

  // Handle denied, deniedForever, whileInUse
  if (permission == LocationPermission.whileInUse) {
    // Request "Allow all the time" for background tracking
    permission = await Geolocator.requestPermission();
  }
  return true;
}
```

#### App Lifecycle Observer (Lines 335-346)
```dart
void didChangeAppLifecycleState(AppLifecycleState state) {
  if (state == AppLifecycleState.resumed) {
    _checkStreamingStatus();
    _updatePendingCount();
    if (_isNetworkOnline && !_isConnected) {
      _connectNats();
    }
  }
}
```
- Reconnects NATS when app returns to foreground
- Updates UI with current state

---

## 2. background_service.dart (Lines: 282)

### Purpose
Handles continuous location streaming in background, even when app is killed.

### Architecture

#### Entry Point Function (Lines 23-158)
```dart
@pragma('vm:entry-point')
void onStart(ServiceInstance service) async {
  DartPluginRegistrant.ensureInitialized();

  // Initialize services (separate instances from foreground)
  final localStorage = LocalStorageService();
  final networkService = NetworkService();
  final natsService = NatsService();

  await networkService.initialize();

  // Load settings from SharedPreferences
  final prefs = await SharedPreferences.getInstance();
  final serverUrl = prefs.getString('nats_server_url') ?? '';
  final pubTopic = prefs.getString('nats_pub_topic') ?? 'device.location';
  final intervalSeconds = prefs.getInt('location_interval') ?? 5;
}
```

**Important:** The `@pragma('vm:entry-point')` annotation tells the compiler this function is called from native code (Android/iOS).

#### Network Change Handler (Lines 47-66)
```dart
networkService.statusStream.listen((isOnline) async {
  if (isOnline && serverUrl.isNotEmpty && !isConnectedToNats) {
    await natsService.connect(serverUrl);
    isConnectedToNats = natsService.isConnected;

    if (isConnectedToNats) {
      await _syncPendingData(localStorage, natsService, pubTopic);
      final pendingCount = await localStorage.getPendingCount();
      service.invoke('pending_count', {'count': pendingCount});
    }
  } else if (!isOnline) {
    // Reset connection state when network goes offline
    isConnectedToNats = false;
  }
});
```

**Critical Logic:**
- Auto-reconnects NATS when network comes online
- Syncs pending data after reconnection
- Resets connection flag when offline (fixes reconnection bug)

#### Location Fetch & Publish (Lines 82-134)
```dart
Future<void> fetchLocation() async {
  final position = await Geolocator.getCurrentPosition(
    desiredAccuracy: LocationAccuracy.high,
  );

  final locationData = {
    'latitude': position.latitude,
    'longitude': position.longitude,
    'altitude': position.altitude,
    'speed': position.speed,
    'accuracy': position.accuracy,
    'heading': position.heading,
    'timestamp': position.timestamp.toIso8601String(),
  };

  // Send to UI
  service.invoke('location_update', locationData);

  // Publish or store based on connectivity
  if (networkService.isConnected && natsService.isConnected) {
    await natsService.publishJson(pubTopic, locationData);

    // Check and sync pending if any
    final pendingCount = await localStorage.getPendingCount();
    if (pendingCount > 0) {
      await _syncPendingData(localStorage, natsService, pubTopic);
    }
  } else {
    // Store locally when offline
    await localStorage.saveLocationData(topic: pubTopic, data: locationData);
  }

  // Update Android notification
  if (service is AndroidServiceInstance) {
    service.setForegroundNotificationInfo(
      title: 'NATS Location',
      content: '${position.latitude}, ${position.longitude} - $status',
    );
  }
}
```

#### Sync Pending Data (Lines 161-196)
```dart
Future<void> _syncPendingData(
  LocalStorageService localStorage,
  NatsService natsService,
  String defaultTopic,
) async {
  if (!natsService.isConnected) return;

  final pending = await localStorage.getPendingLocations();
  if (pending.isEmpty) return;

  final syncedIds = <int>[];

  for (final location in pending) {
    try {
      // Add sync metadata
      final dataWithMeta = {
        ...location.payload,
        '_synced_at': DateTime.now().toIso8601String(),
        '_original_timestamp': location.timestamp.toIso8601String(),
        '_was_offline': true,
      };

      await natsService.publishJson(location.topic, dataWithMeta);
      syncedIds.add(location.id);
    } catch (e) {
      await localStorage.incrementRetryCount(location.id);
    }
  }

  // Delete synced records
  if (syncedIds.isNotEmpty) {
    await localStorage.deletePendingLocations(syncedIds);
  }

  // Cleanup failed records (>10 retries)
  await localStorage.cleanupFailedRecords();
}
```

#### BackgroundService Helper Class (Lines 199-281)
```dart
class BackgroundService {
  static Future<void> initialize() async {
    final service = FlutterBackgroundService();

    // Setup Android notification channel
    const AndroidNotificationChannel channel = AndroidNotificationChannel(
      'location_tracking',
      'Location Tracking',
      importance: Importance.low,
    );

    await service.configure(
      androidConfiguration: AndroidConfiguration(
        onStart: onStart,
        autoStart: false,
        isForegroundMode: true,
        foregroundServiceTypes: [AndroidForegroundType.location],
      ),
      iosConfiguration: IosConfiguration(
        autoStart: false,
        onForeground: onStart,
        onBackground: onIosBackground,
      ),
    );
  }

  static Future<void> start() async {...}
  static Future<void> stop() async {...}
  static void syncNow() {...}
}
```

---

## 3. nats_service.dart (Lines: 228)

### Purpose
NATS messaging client for publish/subscribe operations over WebSocket.

### Key Components

#### Connection Management (Lines 32-115)
```dart
Future<void> connect(String uriString) async {
  // Parse and validate URI
  Uri uri = Uri.parse(uriString);

  _client = Client();

  // Listen to client status changes
  _clientStatusSub = _client!.statusStream.listen((status) {
    final statusStr = status.toString().split('.').last;
    _currentStatus = statusStr;
    _statusController.add(_currentStatus);
  });

  // Connect with retry configuration
  await _client!.connect(
    uri,
    retry: true,
    retryCount: 3,
    retryInterval: 5,
    timeout: 10,
  ).timeout(Duration(seconds: 15));

  if (_client!.connected) {
    _updateStatus('connected');
  }
}
```

**Connection Parameters:**
- `retry: true` - Auto-retry on failure
- `retryCount: 3` - Maximum 3 retry attempts
- `retryInterval: 5` - 5 seconds between retries
- `timeout: 10` - 10 second connection timeout

#### Subscription (Lines 117-149)
```dart
void subscribe(String subject) {
  // Unsubscribe from previous topic
  if (_subscription != null) {
    unsubscribe();
  }

  _subscription = _client!.sub(subject);
  _subscribedTopic = subject;

  _messageStreamSub = _subscription!.stream.listen((message) {
    _messageController.add(message.string);
  });
}
```

#### Publishing (Lines 171-191)
```dart
Future<void> publish(String subject, String data) async {
  if (!_client!.connected) return;
  await _client!.pubString(subject, data);
}

Future<void> publishJson(String subject, Map<String, dynamic> data) async {
  await publish(subject, jsonEncode(data));
}
```

---

## 4. network_service.dart (Lines: 58)

### Purpose
Monitors device network connectivity (WiFi, mobile data, offline).

### Implementation

```dart
class NetworkService {
  final Connectivity _connectivity = Connectivity();
  final _statusController = StreamController<bool>.broadcast();

  bool _isConnected = true;
  bool get isConnected => _isConnected;
  Stream<bool> get statusStream => _statusController.stream;

  Future<void> initialize() async {
    // Check initial status
    final results = await _connectivity.checkConnectivity();
    _updateStatus(results);

    // Listen for changes
    _subscription = _connectivity.onConnectivityChanged.listen((results) {
      _updateStatus(results);
    });
  }

  void _updateStatus(List<ConnectivityResult> results) {
    final wasConnected = _isConnected;

    // Check if any connection is available
    _isConnected = results.isNotEmpty &&
        !results.every((r) => r == ConnectivityResult.none);

    // Only emit if status changed
    if (wasConnected != _isConnected) {
      _statusController.add(_isConnected);
    }
  }
}
```

**Key Design:**
- Emits `true` (online) or `false` (offline)
- Only emits on actual status changes (prevents duplicate events)
- Checks for WiFi, mobile, ethernet, VPN, etc.

---

## 5. local_storage_service.dart (Lines: 164)

### Purpose
SQLite database for offline location queue management.

### Database Schema
```sql
CREATE TABLE pending_locations (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  topic TEXT NOT NULL,
  payload TEXT NOT NULL,           -- JSON-encoded location
  timestamp INTEGER NOT NULL,      -- Milliseconds since epoch
  retry_count INTEGER DEFAULT 0    -- Failed sync attempts
)
```

### Key Operations

#### Save Location (Lines 48-61)
```dart
Future<int> saveLocationData({
  required String topic,
  required Map<String, dynamic> data,
}) async {
  final db = await database;
  return await db.insert(_tableName, {
    'topic': topic,
    'payload': jsonEncode(data),
    'timestamp': DateTime.now().millisecondsSinceEpoch,
    'retry_count': 0,
  });
}
```

#### Get Pending Locations (Lines 64-72)
```dart
Future<List<PendingLocation>> getPendingLocations() async {
  final db = await database;
  final results = await db.query(
    _tableName,
    orderBy: 'timestamp ASC',  // FIFO order
  );
  return results.map((row) => PendingLocation.fromMap(row)).toList();
}
```

#### Retry Management (Lines 101-122)
```dart
Future<void> incrementRetryCount(int id) async {
  await db.rawUpdate(
    'UPDATE $_tableName SET retry_count = retry_count + 1 WHERE id = ?',
    [id],
  );
}

Future<int> cleanupFailedRecords({int maxRetries = 10}) async {
  return await db.delete(
    _tableName,
    where: 'retry_count > ?',
    whereArgs: [maxRetries],
  );
}
```

### PendingLocation Model (Lines 140-163)
```dart
class PendingLocation {
  final int id;
  final String topic;
  final Map<String, dynamic> payload;
  final DateTime timestamp;
  final int retryCount;

  factory PendingLocation.fromMap(Map<String, dynamic> map) {
    return PendingLocation(
      id: map['id'] as int,
      topic: map['topic'] as String,
      payload: jsonDecode(map['payload'] as String),
      timestamp: DateTime.fromMillisecondsSinceEpoch(map['timestamp'] as int),
      retryCount: map['retry_count'] as int,
    );
  }
}
```

---

## 6. location_service.dart (Lines: 106)

### Purpose
Foreground location capture service (alternative to background service).

### Implementation

```dart
class LocationService {
  Timer? _locationTimer;
  final _positionController = StreamController<Position>.broadcast();
  final int streamIntervalSeconds;

  Future<bool> startStreaming() async {
    // Check permissions
    bool serviceEnabled = await Geolocator.isLocationServiceEnabled();
    LocationPermission permission = await Geolocator.checkPermission();

    // Handle permission states
    if (permission == LocationPermission.denied) {
      permission = await Geolocator.requestPermission();
    }

    _isStreaming = true;

    // Get initial position
    await _fetchAndStreamLocation();

    // Stream every N seconds
    _locationTimer = Timer.periodic(
      Duration(seconds: streamIntervalSeconds),
      (_) => _fetchAndStreamLocation(),
    );

    return true;
  }

  Future<void> _fetchAndStreamLocation() async {
    final position = await Geolocator.getCurrentPosition(
      desiredAccuracy: LocationAccuracy.high,
    );
    _lastPosition = position;
    _positionController.add(position);
  }

  void stopStreaming() {
    _isStreaming = false;
    _locationTimer?.cancel();
  }
}
```

**Note:** This service is available but the app primarily uses `BackgroundService` for location streaming since it continues even when app is killed.

---

## Data Flow Diagrams

### Location Streaming Flow
```
┌─────────────────────────────────────────────────────────────┐
│                    BACKGROUND SERVICE                        │
│                                                              │
│  Timer (every 5s)                                           │
│       ↓                                                      │
│  Geolocator.getCurrentPosition()                            │
│       ↓                                                      │
│  Build locationData Map                                      │
│       ↓                                                      │
│  ┌─────────────────┬─────────────────┐                      │
│  ↓ Network+NATS OK ↓ Offline         ↓                      │
│  │                 │                 │                      │
│  │ Publish to NATS │ Store in SQLite │                      │
│  │                 │                 │                      │
│  └────────┬────────┴────────┬────────┘                      │
│           ↓                 ↓                                │
│  service.invoke('location_update', data)                    │
│           ↓                                                  │
│  Update Android Notification                                │
└─────────────────────────────────────────────────────────────┘
            ↓
┌─────────────────────────────────────────────────────────────┐
│                    FOREGROUND UI                             │
│                                                              │
│  service.on('location_update').listen()                     │
│       ↓                                                      │
│  setState(() => _currentPosition = data)                    │
│       ↓                                                      │
│  UI Displays: Lat, Lng, Alt, Speed, Accuracy                │
└─────────────────────────────────────────────────────────────┘
```

### Offline Sync Flow
```
┌─────────────────────────────────────────────────────────────┐
│                 NETWORK GOES OFFLINE                         │
└─────────────────────────────────────────────────────────────┘
                          ↓
┌─────────────────────────────────────────────────────────────┐
│ NetworkService detects → emits false → isConnectedToNats=false│
└─────────────────────────────────────────────────────────────┘
                          ↓
┌─────────────────────────────────────────────────────────────┐
│ Locations saved to SQLite with topic + timestamp            │
└─────────────────────────────────────────────────────────────┘
                          ↓
┌─────────────────────────────────────────────────────────────┐
│                 NETWORK COMES ONLINE                         │
└─────────────────────────────────────────────────────────────┘
                          ↓
┌─────────────────────────────────────────────────────────────┐
│ NetworkService detects → emits true                         │
└─────────────────────────────────────────────────────────────┘
                          ↓
┌─────────────────────────────────────────────────────────────┐
│ Background: Connect to NATS (retry 3x, 5s interval)         │
└─────────────────────────────────────────────────────────────┘
                          ↓
┌─────────────────────────────────────────────────────────────┐
│ _syncPendingData():                                          │
│   1. Query all pending locations (FIFO)                      │
│   2. Add metadata (_synced_at, _was_offline)                │
│   3. Publish each to NATS                                    │
│   4. Delete successful, increment retry for failed          │
│   5. Cleanup records with >10 retries                        │
└─────────────────────────────────────────────────────────────┘
```

---

## Key Design Patterns

### 1. Stream-Based Communication
All services use Dart Streams for reactive updates:
```dart
// Producer
final _statusController = StreamController<bool>.broadcast();
Stream<bool> get statusStream => _statusController.stream;
_statusController.add(value);

// Consumer
_networkService.statusStream.listen((isOnline) {
  // React to changes
});
```

### 2. Separate Isolate Services
Background service runs in separate isolate with its own service instances:
```dart
// Background creates its own instances
void onStart(ServiceInstance service) {
  final localStorage = LocalStorageService();  // Separate instance
  final natsService = NatsService();            // Separate instance
}
```

### 3. Event-Based IPC
Foreground and background communicate via events:
```dart
// Background → Foreground
service.invoke('location_update', locationData);

// Foreground listens
FlutterBackgroundService().on('location_update').listen((event) {...});

// Foreground → Background
FlutterBackgroundService().invoke('stop');
FlutterBackgroundService().invoke('sync_now');
```

### 4. Offline-First with Retry
```dart
// Store when offline
if (!networkOnline || !natsConnected) {
  await localStorage.saveLocationData(topic, data);
}

// Sync with retry tracking
for (final location in pending) {
  try {
    await natsService.publishJson(location.topic, data);
    syncedIds.add(location.id);
  } catch (e) {
    await localStorage.incrementRetryCount(location.id);
  }
}

// Cleanup after max retries
await localStorage.cleanupFailedRecords(maxRetries: 10);
```

---

## Location Data Payload

### Real-Time Payload
```json
{
  "latitude": 37.422160,
  "longitude": -122.084270,
  "altitude": 10.5,
  "speed": 1.2,
  "accuracy": 5.0,
  "heading": 180.0,
  "timestamp": "2024-02-13T10:30:45.123Z"
}
```

### Synced (Was Offline) Payload
```json
{
  "latitude": 37.422160,
  "longitude": -122.084270,
  "altitude": 10.5,
  "speed": 1.2,
  "accuracy": 5.0,
  "heading": 180.0,
  "timestamp": "2024-02-13T10:25:10.456Z",
  "_synced_at": "2024-02-13T10:30:45.123Z",
  "_original_timestamp": "2024-02-13T10:25:10.456Z",
  "_was_offline": true
}
```

---

## Error Handling

| Scenario | Handling |
|----------|----------|
| Location permission denied | Show snackbar, return false |
| Location services disabled | Show snackbar, return false |
| NATS connection timeout | Status = 'timeout', retry up to 3x |
| NATS connection failed | Status = 'error', log details |
| Network goes offline | Store locally, reset NATS flag |
| Sync failed | Increment retry_count |
| Max retries exceeded | Delete record (cleanup) |

---

## Configuration Storage

Using `SharedPreferences`:
```dart
// Keys used
'nats_server_url'    // e.g., "ws://192.168.1.100:8080"
'nats_pub_topic'     // e.g., "device.location"
'nats_sub_topic'     // e.g., "device.location"
'location_interval'  // e.g., 5 (seconds)
```

---

## Summary

This is a well-architected Flutter application implementing:
- **Offline-first** location streaming
- **Background execution** that survives app kill
- **Automatic reconnection** and sync on network recovery
- **Real-time UI updates** via Stream-based IPC
- **Robust error handling** with retry mechanisms