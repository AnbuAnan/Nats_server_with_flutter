import 'dart:async';
import 'dart:convert';

import 'package:dart_nats/dart_nats.dart';
import 'package:flutter/foundation.dart';

class NatsService {
  Client? _client;
  Subscription? _subscription;
  StreamSubscription? _clientStatusSub;
  StreamSubscription? _messageStreamSub;

  final _statusController = StreamController<String>.broadcast();
  Stream<String> get statusStream => _statusController.stream;
  String _currentStatus = 'Disconnected';
  String get currentStatus => _currentStatus;

  final _messageController = StreamController<String>.broadcast();
  Stream<String> get messageStream => _messageController.stream;

  // Subscription state
  String? _subscribedTopic;
  String? get subscribedTopic => _subscribedTopic;
  bool get isSubscribed => _subscription != null && _subscribedTopic != null;

  bool get isConnected => _currentStatus == 'connected';

  void _log(String message) {
    debugPrint('[NatsService] $message');
  }

  Future<void> connect(String uriString) async {
    _log('=== Connection attempt started ===');
    _log('Input URI: $uriString');

    // Cancel previous status subscription if exists
    await _clientStatusSub?.cancel();

    // Parse and validate URI
    Uri uri;
    try {
      uri = Uri.parse(uriString);
      _log('Parsed URI: $uri');
      _log('  Scheme: ${uri.scheme}');
      _log('  Host: ${uri.host}');
      _log('  Port: ${uri.port}');
    } catch (e) {
      _log('ERROR: Failed to parse URI: $e');
      _updateStatus('error: invalid URI');
      return;
    }

    // Warn about protocol issues
    if (uri.scheme == 'nats') {
      _log('WARNING: Using nats:// scheme. On mobile, use wss:// for secure WebSocket.');
      _log('  Change to: wss://${uri.host}:8080');
    }
    if (uri.scheme == 'ws') {
      _log('WARNING: Using ws:// (insecure). Consider using wss:// for secure WebSocket.');
    }

    _client = Client();
    _log('Client created');

    _clientStatusSub = _client!.statusStream.listen(
      (status) {
        final statusStr = status.toString().split('.').last;
        _log('Status changed: $statusStr');
        _currentStatus = statusStr;
        _statusController.add(_currentStatus);
      },
      onError: (error) {
        _log('Status stream error: $error');
      },
    );

    try {
      _updateStatus('connecting');
      _log('Calling client.connect()...');

      await _client!.connect(
        uri,
        retry: true,
        retryCount: 3,
        retryInterval: 5,
        timeout: 10,
      ).timeout(
        const Duration(seconds: 15),
        onTimeout: () {
          _log('ERROR: Connection timed out after 15 seconds');
          throw TimeoutException('Connection timed out');
        },
      );

      _log('connect() completed');
      _log('Client connected: ${_client!.connected}');

      if (_client!.connected) {
        _updateStatus('connected');
        _log('=== Successfully connected ===');
      } else {
        _log('WARNING: connect() returned but client not connected');
        _updateStatus('failed');
      }
    } on TimeoutException catch (e) {
      _log('ERROR: Timeout - $e');
      _updateStatus('timeout');
    } catch (e, stack) {
      _log('ERROR: Connection failed');
      _log('  Exception: $e');
      _log('  Type: ${e.runtimeType}');
      _log('  Stack: $stack');
      _updateStatus('error');
    }
  }

  void subscribe(String subject) {
    _log('Subscribe to: $subject');
    if (_client == null) {
      _log('ERROR: Cannot subscribe - client is null');
      return;
    }
    if (!_client!.connected) {
      _log('WARNING: Client not connected, subscribing anyway');
    }

    // Unsubscribe from previous topic if exists
    if (_subscription != null) {
      unsubscribe();
    }

    try {
      _subscription = _client!.sub(subject);
      _subscribedTopic = subject;
      _messageStreamSub = _subscription!.stream.listen(
        (message) {
          _log('Message received on $subject: ${message.string}');
          _messageController.add(message.string);
        },
        onError: (error) {
          _log('Subscription error: $error');
        },
      );
      _log('Subscription created successfully for: $subject');
    } catch (e) {
      _log('ERROR: Failed to subscribe: $e');
      _subscribedTopic = null;
    }
  }

  void unsubscribe() {
    if (_subscription == null) {
      _log('No active subscription to unsubscribe');
      return;
    }

    try {
      _log('Unsubscribing from: $_subscribedTopic');
      _messageStreamSub?.cancel();
      _messageStreamSub = null;
      _subscription!.unSub();
      _subscription = null;
      final topic = _subscribedTopic;
      _subscribedTopic = null;
      _log('Unsubscribed successfully from: $topic');
    } catch (e) {
      _log('ERROR: Failed to unsubscribe: $e');
    }
  }

  Future<void> publish(String subject, String data) async {
    if (_client == null) {
      _log('ERROR: Cannot publish - client is null');
      return;
    }
    if (!_client!.connected) {
      _log('WARNING: Cannot publish - not connected');
      return;
    }

    try {
      await _client!.pubString(subject, data);
      _log('Published to $subject: ${data.length} chars');
    } catch (e) {
      _log('ERROR: Publish failed: $e');
    }
  }

  Future<void> publishJson(String subject, Map<String, dynamic> data) async {
    await publish(subject, jsonEncode(data));
  }

  void _updateStatus(String status) {
    _log('Updating status: $_currentStatus -> $status');
    _currentStatus = status;
    _statusController.add(status);
  }

  Future<void> disconnect() async {
    _log('Disconnecting...');
    try {
      // Unsubscribe first
      if (_subscription != null) {
        _messageStreamSub?.cancel();
        _messageStreamSub = null;
        _subscription!.unSub();
        _subscription = null;
        _subscribedTopic = null;
        _log('Subscription cancelled');
      }
      await _clientStatusSub?.cancel();
      _clientStatusSub = null;
      await _client?.close();
      _client = null;
      _updateStatus('disconnected');
      _log('Disconnected successfully');
    } catch (e) {
      _log('ERROR: Disconnect failed: $e');
    }
  }

  void dispose() {
    _log('Disposing NatsService');
    _statusController.close();
    _messageController.close();
  }
}
