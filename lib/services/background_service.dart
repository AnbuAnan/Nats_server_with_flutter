import 'dart:async';
import 'dart:ui';

import 'package:flutter/widgets.dart';
import 'package:flutter_background_service/flutter_background_service.dart';
import 'package:flutter_local_notifications/flutter_local_notifications.dart';
import 'package:geolocator/geolocator.dart';
import 'package:shared_preferences/shared_preferences.dart';

import 'local_storage_service.dart';
import 'nats_service.dart';
import 'network_service.dart';

// Top-level function for iOS background
@pragma('vm:entry-point')
Future<bool> onIosBackground(ServiceInstance service) async {
  WidgetsFlutterBinding.ensureInitialized();
  DartPluginRegistrant.ensureInitialized();
  return true;
}

// Top-level function for background service entry point
@pragma('vm:entry-point')
void onStart(ServiceInstance service) async {
  DartPluginRegistrant.ensureInitialized();

  debugPrint('[BackgroundService] Background service started');

  final localStorage = LocalStorageService();
  final networkService = NetworkService();
  final natsService = NatsService();

  await networkService.initialize();

  Timer? locationTimer;
  bool isConnectedToNats = false;

  // Load saved settings
  final prefs = await SharedPreferences.getInstance();
  final serverUrl = prefs.getString('nats_server_url') ?? '';
  final pubTopic = prefs.getString('nats_pub_topic') ?? 'device.location';
  final intervalSeconds = prefs.getInt('location_interval') ?? 5;

  debugPrint('[BackgroundService] Settings: Server=$serverUrl, Topic=$pubTopic, Interval=${intervalSeconds}s');

  // Listen for network changes
  networkService.statusStream.listen((isOnline) async {
    debugPrint('[BackgroundService] Network: ${isOnline ? "online" : "offline"}');

    if (isOnline && serverUrl.isNotEmpty && !isConnectedToNats) {
      await natsService.connect(serverUrl);
      isConnectedToNats = natsService.isConnected;

      if (isConnectedToNats) {
        await _syncPendingData(localStorage, natsService, pubTopic);
        // Update UI with new pending count after sync
        final pendingCount = await localStorage.getPendingCount();
        service.invoke('pending_count', {'count': pendingCount});
      }
    } else if (!isOnline) {
      // CRITICAL: Reset connection state when network goes offline
      // This ensures reconnection logic runs when network comes back
      isConnectedToNats = false;
      debugPrint('[BackgroundService] Marked NATS as disconnected due to network loss');
    }
  });

  // Listen for NATS status changes
  natsService.statusStream.listen((status) {
    isConnectedToNats = status == 'connected';
    debugPrint('[BackgroundService] NATS status: $status');
    service.invoke('nats_status', {'status': status});
  });

  // Connect to NATS if we have a URL and network
  if (serverUrl.isNotEmpty && networkService.isConnected) {
    await natsService.connect(serverUrl);
    isConnectedToNats = natsService.isConnected;
  }

  // Function to fetch and send location
  Future<void> fetchLocation() async {
    try {
      final position = await Geolocator.getCurrentPosition(
        desiredAccuracy: LocationAccuracy.high,
      ).timeout(
        const Duration(seconds: 30),
        onTimeout: () {
          throw TimeoutException('Location request timed out');
        },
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

      debugPrint('[BackgroundService] Location: ${position.latitude.toStringAsFixed(6)}, ${position.longitude.toStringAsFixed(6)}');

      // Send to UI
      service.invoke('location_update', locationData);

      // Try to publish or store locally
      if (networkService.isConnected && natsService.isConnected) {
        await natsService.publishJson(pubTopic, locationData);
        debugPrint('[BackgroundService] Published to NATS');

        final pendingCount = await localStorage.getPendingCount();
        if (pendingCount > 0) {
          await _syncPendingData(localStorage, natsService, pubTopic);
        }
      } else {
        await localStorage.saveLocationData(topic: pubTopic, data: locationData);
        final count = await localStorage.getPendingCount();
        debugPrint('[BackgroundService] Stored locally. Pending: $count');
        service.invoke('pending_count', {'count': count});
      }

      // Update notification
      if (service is AndroidServiceInstance) {
        final pendingCount = await localStorage.getPendingCount();
        final status = networkService.isConnected && natsService.isConnected
            ? 'Connected'
            : 'Offline ($pendingCount pending)';

        service.setForegroundNotificationInfo(
          title: 'NATS Location',
          content: '${position.latitude.toStringAsFixed(4)}, ${position.longitude.toStringAsFixed(4)} - $status',
        );
      }
    } catch (e) {
      debugPrint('[BackgroundService] Error: $e');
    }
  }

  // Start location timer
  locationTimer = Timer.periodic(
    Duration(seconds: intervalSeconds),
    (_) => fetchLocation(),
  );

  // Get initial location
  fetchLocation();

  // Handle stop command
  service.on('stop').listen((event) {
    debugPrint('[BackgroundService] Stop command received');
    locationTimer?.cancel();
    natsService.disconnect();
    service.stopSelf();
  });

  // Handle sync command
  service.on('sync_now').listen((event) async {
    debugPrint('[BackgroundService] Manual sync requested');
    await _syncPendingData(localStorage, natsService, pubTopic);
  });
}

// Sync pending data helper
Future<void> _syncPendingData(
  LocalStorageService localStorage,
  NatsService natsService,
  String defaultTopic,
) async {
  if (!natsService.isConnected) return;

  final pending = await localStorage.getPendingLocations();
  if (pending.isEmpty) return;

  debugPrint('[BackgroundService] Syncing ${pending.length} pending...');
  final syncedIds = <int>[];

  for (final location in pending) {
    try {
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

  if (syncedIds.isNotEmpty) {
    await localStorage.deletePendingLocations(syncedIds);
    debugPrint('[BackgroundService] Synced ${syncedIds.length}/${pending.length}');
  }

  await localStorage.cleanupFailedRecords();
}

/// Background service helper class
class BackgroundService {
  static const String _notificationChannelId = 'location_tracking';
  static const String _notificationChannelName = 'Location Tracking';

  /// Initialize and configure the background service
  static Future<void> initialize() async {
    debugPrint('[BackgroundService] Initializing...');

    final service = FlutterBackgroundService();

    // Setup notification channel for Android
    const AndroidNotificationChannel channel = AndroidNotificationChannel(
      _notificationChannelId,
      _notificationChannelName,
      description: 'Used for location tracking in background',
      importance: Importance.low,
    );

    final FlutterLocalNotificationsPlugin flutterLocalNotificationsPlugin =
        FlutterLocalNotificationsPlugin();

    await flutterLocalNotificationsPlugin
        .resolvePlatformSpecificImplementation<
            AndroidFlutterLocalNotificationsPlugin>()
        ?.createNotificationChannel(channel);

    await service.configure(
      androidConfiguration: AndroidConfiguration(
        onStart: onStart,
        autoStart: false,
        isForegroundMode: true,
        notificationChannelId: _notificationChannelId,
        initialNotificationTitle: 'NATS Location',
        initialNotificationContent: 'Starting location tracking...',
        foregroundServiceNotificationId: 888,
        foregroundServiceTypes: [AndroidForegroundType.location],
      ),
      iosConfiguration: IosConfiguration(
        autoStart: false,
        onForeground: onStart,
        onBackground: onIosBackground,
      ),
    );

    debugPrint('[BackgroundService] Configured');
  }

  /// Start the background service
  static Future<void> start() async {
    final service = FlutterBackgroundService();
    final isRunning = await service.isRunning();

    if (!isRunning) {
      debugPrint('[BackgroundService] Starting...');
      await service.startService();
    } else {
      debugPrint('[BackgroundService] Already running');
    }
  }

  /// Stop the background service
  static Future<void> stop() async {
    final service = FlutterBackgroundService();
    final isRunning = await service.isRunning();

    if (isRunning) {
      debugPrint('[BackgroundService] Stopping...');
      service.invoke('stop');
    }
  }

  /// Check if service is running
  static Future<bool> isRunning() async {
    final service = FlutterBackgroundService();
    return await service.isRunning();
  }

  /// Trigger manual sync
  static void syncNow() {
    final service = FlutterBackgroundService();
    service.invoke('sync_now');
  }
}
