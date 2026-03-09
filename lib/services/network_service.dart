import 'dart:async';

import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:flutter/foundation.dart';

/// Monitors network connectivity status
class NetworkService {
  final Connectivity _connectivity = Connectivity();
  StreamSubscription<List<ConnectivityResult>>? _subscription;

  final _statusController = StreamController<bool>.broadcast();
  Stream<bool> get statusStream => _statusController.stream;

  bool _isConnected = true;
  bool get isConnected => _isConnected;

  void _log(String message) {
    debugPrint('[NetworkService] $message');
  }

  /// Initialize network monitoring
  Future<void> initialize() async {
    _log('Initializing network monitoring...');

    // Check initial status
    final results = await _connectivity.checkConnectivity();
    _updateStatus(results);

    // Listen for changes
    _subscription = _connectivity.onConnectivityChanged.listen((results) {
      _updateStatus(results);
    });

    _log('Network monitoring initialized. Connected: $_isConnected');
  }

  void _updateStatus(List<ConnectivityResult> results) {
    final wasConnected = _isConnected;

    // Check if any connection is available (not none)
    _isConnected = results.isNotEmpty &&
        !results.every((r) => r == ConnectivityResult.none);

    _log('Connectivity: ${results.map((r) => r.name).join(", ")} -> isConnected: $_isConnected');

    // Only emit if status actually changed
    if (wasConnected != _isConnected) {
      _log('Network status changed: ${wasConnected ? "online" : "offline"} -> ${_isConnected ? "online" : "offline"}');
      _statusController.add(_isConnected);
    }
  }

  void dispose() {
    _subscription?.cancel();
    _statusController.close();
    _log('Network service disposed');
  }
}