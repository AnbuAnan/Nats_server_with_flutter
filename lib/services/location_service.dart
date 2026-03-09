import 'dart:async';

import 'package:flutter/foundation.dart';
import 'package:geolocator/geolocator.dart';

class LocationService {
  Timer? _locationTimer;

  final _positionController = StreamController<Position>.broadcast();
  Stream<Position> get positionStream => _positionController.stream;

  final _errorController = StreamController<String>.broadcast();
  Stream<String> get errorStream => _errorController.stream;

  Position? _lastPosition;
  Position? get lastPosition => _lastPosition;

  bool _isStreaming = false;
  bool get isStreaming => _isStreaming;

  /// Stream interval in seconds
  final int streamIntervalSeconds;

  LocationService({this.streamIntervalSeconds = 5});

  void _log(String message) {
    debugPrint('[LocationService] $message');
  }

  Future<bool> startStreaming() async {
    _log('Starting location streaming (every ${streamIntervalSeconds}s)...');

    bool serviceEnabled = await Geolocator.isLocationServiceEnabled();
    if (!serviceEnabled) {
      _errorController.add(
        'Location services are disabled. Please enable them.',
      );
      _log('ERROR: Location services disabled');
      return false;
    }

    LocationPermission permission = await Geolocator.checkPermission();
    if (permission == LocationPermission.denied) {
      permission = await Geolocator.requestPermission();
      if (permission == LocationPermission.denied) {
        _errorController.add('Location permission denied.');
        _log('ERROR: Permission denied');
        return false;
      }
    }
    if (permission == LocationPermission.deniedForever) {
      _errorController.add(
        'Location permission permanently denied. Open app settings.',
      );
      _log('ERROR: Permission permanently denied');
      return false;
    }

    _isStreaming = true;

    // Get initial position immediately
    await _fetchAndStreamLocation();

    // Then stream every N seconds
    _locationTimer = Timer.periodic(
      Duration(seconds: streamIntervalSeconds),
      (_) => _fetchAndStreamLocation(),
    );

    _log('Location streaming started');
    return true;
  }

  Future<void> _fetchAndStreamLocation() async {
    if (!_isStreaming) return;

    try {
      final position = await Geolocator.getCurrentPosition(
        desiredAccuracy: LocationAccuracy.high,
      ).timeout(
        const Duration(seconds: 30),
        onTimeout: () {
          throw TimeoutException('Location request timed out');
        },
      );

      _lastPosition = position;
      _positionController.add(position);
      _log(
        'Location: ${position.latitude.toStringAsFixed(6)}, ${position.longitude.toStringAsFixed(6)}',
      );
    } catch (e) {
      _log('ERROR fetching location: $e');
      _errorController.add('Location error: $e');
    }
  }

  void stopStreaming() {
    _log('Stopping location streaming');
    _isStreaming = false;
    _locationTimer?.cancel();
    _locationTimer = null;
  }

  void dispose() {
    stopStreaming();
    _positionController.close();
    _errorController.close();
  }
}
