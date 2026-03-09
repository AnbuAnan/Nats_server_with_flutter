import 'dart:async';

import 'package:flutter/material.dart';
import 'package:flutter_background_service/flutter_background_service.dart';
import 'package:geolocator/geolocator.dart';
import 'package:shared_preferences/shared_preferences.dart';

import 'services/background_service.dart';
import 'services/local_storage_service.dart';
import 'services/nats_service.dart';
import 'services/network_service.dart';

void main() async {
  WidgetsFlutterBinding.ensureInitialized();

  // Initialize background service
  await BackgroundService.initialize();

  runApp(const NatsLocationApp());
}

class NatsLocationApp extends StatelessWidget {
  const NatsLocationApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'NATS Location',
      debugShowCheckedModeBanner: false,
      theme: ThemeData(
        colorScheme: ColorScheme.fromSeed(seedColor: Colors.teal),
        useMaterial3: true,
      ),
      home: const HomePage(),
    );
  }
}

class HomePage extends StatefulWidget {
  const HomePage({super.key});

  @override
  State<HomePage> createState() => _HomePageState();
}

class _HomePageState extends State<HomePage> with WidgetsBindingObserver {
  final _natsService = NatsService();
  final _networkService = NetworkService();
  final _localStorage = LocalStorageService();

  final _serverUrlController = TextEditingController(
    text: '',
  );
  final _pubTopicController = TextEditingController(text: 'test.loc');
  final _subTopicController = TextEditingController(text: 'test.loc');

  String _natsStatus = 'disconnected';
  bool _isConnected = false;
  bool _isStreaming = false;
  bool _isNetworkOnline = true;
  bool _isSubscribed = false;
  String? _subscribedTopic;
  int _pendingCount = 0;
  Map<String, dynamic>? _currentPosition;
  final List<String> _messages = [];

  StreamSubscription? _natsStatusSub;
  StreamSubscription? _natsMessageSub;
  StreamSubscription? _networkStatusSub;
  StreamSubscription? _bgLocationSub;
  StreamSubscription? _bgNatsStatusSub;
  StreamSubscription? _bgPendingCountSub;

  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addObserver(this);

    _initializeServices();
    _loadSavedSettings();
    _checkStreamingStatus();
  }

  Future<void> _initializeServices() async {
    // Initialize network monitoring
    await _networkService.initialize();

    _networkStatusSub = _networkService.statusStream.listen((isOnline) {
      setState(() => _isNetworkOnline = isOnline);

      if (isOnline && !_isConnected) {
        _connectNats();
      }
    });

    setState(() => _isNetworkOnline = _networkService.isConnected);

    // Listen to NATS status
    _natsStatusSub = _natsService.statusStream.listen((status) async {
      setState(() {
        _natsStatus = status;
        _isConnected = status == 'connected';
      });

      // CRITICAL: Reset subscription state when NATS disconnects
      // This ensures subscription is restored on reconnection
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

    // CRITICAL: Connect to NATS on app start if network is already online
    // (The stream listener only fires on CHANGES, not initial state)
    if (_networkService.isConnected && !_isConnected) {
      _connectNats();
    }

    // Listen to NATS messages
    _natsMessageSub = _natsService.messageStream.listen((msg) {
      setState(() {
        _messages.insert(0, msg);
        if (_messages.length > 50) _messages.removeLast();
      });
    });

    // Listen to background service updates
    _setupBackgroundServiceListeners();

    // Update pending count
    _updatePendingCount();
  }

  void _setupBackgroundServiceListeners() {
    final service = FlutterBackgroundService();

    _bgLocationSub = service.on('location_update').listen((event) {
      if (event != null) {
        setState(() {
          _currentPosition = event;
        });
      }
    });

    _bgNatsStatusSub = service.on('nats_status').listen((event) {
      if (event != null && _isStreaming) {
        setState(() {
          _natsStatus = event['status'] as String;
          _isConnected = _natsStatus == 'connected';
        });
      }
    });

    _bgPendingCountSub = service.on('pending_count').listen((event) {
      if (event != null) {
        setState(() {
          _pendingCount = event['count'] as int;
        });
      }
    });
  }

  Future<void> _loadSavedSettings() async {
    final prefs = await SharedPreferences.getInstance();
    final savedUrl = prefs.getString('nats_server_url');
    final savedTopic = prefs.getString('nats_pub_topic');
    final savedSubTopic = prefs.getString('nats_sub_topic');

    if (savedUrl != null && savedUrl.isNotEmpty) {
      _serverUrlController.text = savedUrl;
    }
    if (savedTopic != null && savedTopic.isNotEmpty) {
      _pubTopicController.text = savedTopic;
    }
    if (savedSubTopic != null && savedSubTopic.isNotEmpty) {
      _subTopicController.text = savedSubTopic;
    }
  }

  Future<void> _saveSettings() async {
    final prefs = await SharedPreferences.getInstance();
    await prefs.setString('nats_server_url', _serverUrlController.text.trim());
    await prefs.setString('nats_pub_topic', _pubTopicController.text.trim());
    await prefs.setInt('location_interval', 5);
  }

  Future<void> _checkStreamingStatus() async {
    final isRunning = await BackgroundService.isRunning();
    setState(() => _isStreaming = isRunning);
  }

  Future<void> _updatePendingCount() async {
    final count = await _localStorage.getPendingCount();
    setState(() => _pendingCount = count);
  }

  Future<void> _connectNats() async {
    await _natsService.connect(_serverUrlController.text.trim());
  }

  Future<void> _restoreSubscription() async {
    final prefs = await SharedPreferences.getInstance();
    final savedSubTopic = prefs.getString('nats_sub_topic');

    if (savedSubTopic != null && savedSubTopic.isNotEmpty) {
      debugPrint('[Main] Restoring subscription to: $savedSubTopic');
      _natsService.subscribe(savedSubTopic);
      setState(() {
        _isSubscribed = true;
        _subscribedTopic = savedSubTopic;
        _subTopicController.text = savedSubTopic;
      });
    }
  }

  Future<void> _disconnectNats() async {
    await _natsService.disconnect();
    setState(() {
      _isSubscribed = false;
      _subscribedTopic = null;
    });
  }

  Future<void> _subscribeToTopic() async {
    final topic = _subTopicController.text.trim();
    _natsService.subscribe(topic);
    setState(() {
      _isSubscribed = true;
      _subscribedTopic = topic;
    });
    // Save subscription topic for auto-restore on app restart
    final prefs = await SharedPreferences.getInstance();
    await prefs.setString('nats_sub_topic', topic);
    _showSnackBar('Subscribed to: $topic');
  }

  Future<void> _unsubscribeFromTopic() async {
    _natsService.unsubscribe();
    final previousTopic = _subscribedTopic;
    setState(() {
      _isSubscribed = false;
      _subscribedTopic = null;
    });
    // Clear saved subscription topic
    final prefs = await SharedPreferences.getInstance();
    await prefs.remove('nats_sub_topic');
    _showSnackBar('Unsubscribed from: $previousTopic');
  }

  // Single button - streams in all states (foreground, background, killed)
  Future<void> _toggleStreaming() async {
    if (_isStreaming) {
      await BackgroundService.stop();
      setState(() {
        _isStreaming = false;
        _currentPosition = null;
      });
      _showSnackBar('Location streaming stopped');
    } else {
      final hasPermission = await _checkLocationPermission();
      if (!hasPermission) return;

      await _saveSettings();
      await BackgroundService.start();
      setState(() => _isStreaming = true);
      _showSnackBar('Location streaming started');
    }
  }

  Future<bool> _checkLocationPermission() async {
    bool serviceEnabled = await Geolocator.isLocationServiceEnabled();
    if (!serviceEnabled) {
      _showSnackBar('Location services are disabled. Please enable them.');
      return false;
    }

    LocationPermission permission = await Geolocator.checkPermission();
    if (permission == LocationPermission.denied) {
      permission = await Geolocator.requestPermission();
      if (permission == LocationPermission.denied) {
        _showSnackBar('Location permission denied.');
        return false;
      }
    }
    if (permission == LocationPermission.deniedForever) {
      _showSnackBar(
        'Location permission permanently denied. Open app settings.',
      );
      return false;
    }

    // Request background location permission
    if (permission == LocationPermission.whileInUse) {
      _showSnackBar('Please grant "Allow all the time" location permission');
      permission = await Geolocator.requestPermission();
    }

    return true;
  }

  Future<void> _syncPendingData() async {
    if (!_isConnected) {
      _showSnackBar('Cannot sync - not connected to NATS');
      return;
    }

    _showSnackBar('Syncing pending data...');
    BackgroundService.syncNow();

    await Future.delayed(const Duration(seconds: 2));
    await _updatePendingCount();
  }

  Future<void> _clearPendingData() async {
    await _localStorage.clearAll();
    await _updatePendingCount();
    _showSnackBar('Cleared all pending data');
  }

  void _showSnackBar(String message) {
    if (!mounted) return;
    ScaffoldMessenger.of(context).showSnackBar(
      SnackBar(content: Text(message), duration: const Duration(seconds: 3)),
    );
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    debugPrint('[Main] App lifecycle state: $state');

    if (state == AppLifecycleState.resumed) {
      _checkStreamingStatus();
      _updatePendingCount();
      // Reconnect to NATS if network is available but not connected
      if (_isNetworkOnline && !_isConnected) {
        _connectNats();
      }
    }
  }

  @override
  void dispose() {
    WidgetsBinding.instance.removeObserver(this);
    _natsStatusSub?.cancel();
    _natsMessageSub?.cancel();
    _networkStatusSub?.cancel();
    _bgLocationSub?.cancel();
    _bgNatsStatusSub?.cancel();
    _bgPendingCountSub?.cancel();
    _natsService.disconnect();
    _natsService.dispose();
    _networkService.dispose();
    _serverUrlController.dispose();
    _pubTopicController.dispose();
    _subTopicController.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: const Text('NATS Location'),
        backgroundColor: Theme.of(context).colorScheme.inversePrimary,
        actions: [
          Padding(
            padding: const EdgeInsets.only(right: 8),
            child: Icon(
              _isNetworkOnline ? Icons.wifi : Icons.wifi_off,
              color: _isNetworkOnline ? Colors.green : Colors.red,
            ),
          ),
        ],
      ),
      body: SingleChildScrollView(
        padding: const EdgeInsets.all(16),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            // Network & Sync Status
            _buildStatusCard(),
            const SizedBox(height: 12),

            // NATS Connection
            _buildCard(
              title: 'NATS Connection',
              icon: Icons.cloud,
              children: [
                TextField(
                  controller: _serverUrlController,
                  decoration: const InputDecoration(
                    labelText: 'Server URL',
                    hintText: 'ws://YOUR_IP:8080',
                    helperText: 'Use ws:// for secure WebSocket connection',
                    border: OutlineInputBorder(),
                  ),
                ),
                const SizedBox(height: 8),
                Row(
                  children: [
                    Expanded(
                      child: ElevatedButton.icon(
                        onPressed: _isConnected
                            ? _disconnectNats
                            : _connectNats,
                        icon: Icon(_isConnected ? Icons.link_off : Icons.link),
                        label: Text(_isConnected ? 'Disconnect' : 'Connect'),
                      ),
                    ),
                    const SizedBox(width: 12),
                    Chip(
                      label: Text(_natsStatus),
                      backgroundColor: _isConnected
                          ? Colors.green[100]
                          : Colors.red[100],
                    ),
                  ],
                ),
              ],
            ),
            const SizedBox(height: 12),

            // Subscribe
            _buildCard(
              title: 'Subscribe',
              icon: Icons.mail,
              children: [
                Row(
                  children: [
                    Expanded(
                      child: TextField(
                        controller: _subTopicController,
                        enabled: !_isSubscribed,
                        decoration: InputDecoration(
                          labelText: 'Subscribe Topic',
                          border: const OutlineInputBorder(),
                          suffixIcon: _isSubscribed
                              ? const Icon(
                                  Icons.check_circle,
                                  color: Colors.green,
                                )
                              : null,
                        ),
                      ),
                    ),
                    const SizedBox(width: 8),
                    ElevatedButton(
                      onPressed: _isConnected && !_isSubscribed
                          ? _subscribeToTopic
                          : null,
                      child: const Text('Subscribe'),
                    ),
                  ],
                ),
                if (_isSubscribed) ...[
                  const SizedBox(height: 12),
                  Row(
                    children: [
                      Expanded(
                        child: Container(
                          padding: const EdgeInsets.symmetric(
                            horizontal: 12,
                            vertical: 8,
                          ),
                          decoration: BoxDecoration(
                            color: Colors.green[50],
                            borderRadius: BorderRadius.circular(8),
                            border: Border.all(color: Colors.green[200]!),
                          ),
                          child: Row(
                            children: [
                              const Icon(
                                Icons.notifications_active,
                                color: Colors.green,
                                size: 18,
                              ),
                              const SizedBox(width: 8),
                              Expanded(
                                child: Text(
                                  'Subscribed to: $_subscribedTopic',
                                  style: TextStyle(
                                    color: Colors.green[800],
                                    fontSize: 13,
                                  ),
                                ),
                              ),
                            ],
                          ),
                        ),
                      ),
                      const SizedBox(width: 8),
                      ElevatedButton.icon(
                        onPressed: _unsubscribeFromTopic,
                        icon: const Icon(Icons.unsubscribe, size: 18),
                        label: const Text('Unsubscribe'),
                        style: ElevatedButton.styleFrom(
                          backgroundColor: Colors.red[100],
                          foregroundColor: Colors.red[800],
                        ),
                      ),
                    ],
                  ),
                ],
              ],
            ),
            const SizedBox(height: 12),

            // Location Streaming
            _buildCard(
              title: 'Location Streaming',
              icon: Icons.location_on,
              children: [
                TextField(
                  controller: _pubTopicController,
                  decoration: const InputDecoration(
                    labelText: 'Publish Topic',
                    border: OutlineInputBorder(),
                  ),
                ),
                const SizedBox(height: 12),

                // Single Streaming Button
                ElevatedButton.icon(
                  onPressed: _toggleStreaming,
                  icon: Icon(_isStreaming ? Icons.stop : Icons.play_arrow),
                  label: Text(
                    _isStreaming ? 'Stop Streaming' : 'Start Streaming',
                  ),
                  style: ElevatedButton.styleFrom(
                    backgroundColor: _isStreaming
                        ? Colors.red[100]
                        : Colors.green[100],
                    minimumSize: const Size(double.infinity, 50),
                  ),
                ),

                if (_isStreaming)
                  const Padding(
                    padding: EdgeInsets.only(top: 8),
                    child: Row(
                      children: [
                        Icon(Icons.info_outline, size: 16, color: Colors.blue),
                        SizedBox(width: 4),
                        Expanded(
                          child: Text(
                            'Streams in all states: foreground, background & killed',
                            style: TextStyle(fontSize: 11, color: Colors.blue),
                          ),
                        ),
                      ],
                    ),
                  ),

                // Current Position Display
                if (_currentPosition != null) ...[
                  const SizedBox(height: 12),
                  const Divider(),
                  _buildLocationInfo(),
                ],
              ],
            ),
            const SizedBox(height: 12),

            // Messages
            _buildMessagesCard(),
          ],
        ),
      ),
    );
  }

  // Helper to safely convert num to double
  double _toDouble(dynamic value) {
    if (value is double) return value;
    if (value is int) return value.toDouble();
    return 0.0;
  }

  Widget _buildLocationInfo() {
    final pos = _currentPosition;
    if (pos == null) return const SizedBox.shrink();
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        Text('Lat: ${_toDouble(pos['latitude']).toStringAsFixed(6)}'),
        Text('Lng: ${_toDouble(pos['longitude']).toStringAsFixed(6)}'),
        Text('Alt: ${_toDouble(pos['altitude']).toStringAsFixed(1)} m'),
        Text('Speed: ${_toDouble(pos['speed']).toStringAsFixed(1)} m/s'),
        Text('Accuracy: ${_toDouble(pos['accuracy']).toStringAsFixed(1)} m'),
      ],
    );
  }

  Widget _buildStatusCard() {
    return Card(
      color: _isNetworkOnline ? Colors.green[50] : Colors.orange[50],
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Row(
          children: [
            Icon(
              _isNetworkOnline ? Icons.cloud_done : Icons.cloud_off,
              color: _isNetworkOnline ? Colors.green : Colors.orange,
            ),
            const SizedBox(width: 12),
            Expanded(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(
                    _isNetworkOnline ? 'Online' : 'Offline Mode',
                    style: TextStyle(
                      fontWeight: FontWeight.bold,
                      color: _isNetworkOnline
                          ? Colors.green[800]
                          : Colors.orange[800],
                    ),
                  ),
                  if (_pendingCount > 0)
                    Text(
                      '$_pendingCount locations pending sync',
                      style: TextStyle(fontSize: 12, color: Colors.orange[700]),
                    ),
                ],
              ),
            ),
            if (_pendingCount > 0) ...[
              TextButton.icon(
                onPressed: _isConnected ? _syncPendingData : null,
                icon: const Icon(Icons.sync, size: 18),
                label: const Text('Sync'),
              ),
              IconButton(
                onPressed: _clearPendingData,
                icon: const Icon(Icons.delete_outline, size: 20),
                tooltip: 'Clear pending',
              ),
            ],
          ],
        ),
      ),
    );
  }

  Widget _buildMessagesCard() {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(16),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              children: [
                const Icon(Icons.message, size: 20),
                const SizedBox(width: 8),
                Text(
                  'Received Messages (${_messages.length})',
                  style: const TextStyle(
                    fontSize: 16,
                    fontWeight: FontWeight.bold,
                  ),
                ),
                const Spacer(),
                if (_messages.isNotEmpty)
                  TextButton.icon(
                    onPressed: () => setState(() => _messages.clear()),
                    icon: const Icon(Icons.clear_all, size: 18),
                    label: const Text('Clear'),
                  ),
              ],
            ),
            const Divider(),
            Container(
              height: 200,
              decoration: BoxDecoration(
                color: Colors.grey[100],
                borderRadius: BorderRadius.circular(8),
                border: Border.all(color: Colors.grey[300]!),
              ),
              child: _messages.isEmpty
                  ? const Center(
                      child: Text(
                        'No messages received yet.\nSubscribe to a topic and wait for messages.',
                        textAlign: TextAlign.center,
                        style: TextStyle(color: Colors.grey),
                      ),
                    )
                  : ListView.builder(
                      padding: const EdgeInsets.all(8),
                      itemCount: _messages.length,
                      itemBuilder: (context, index) {
                        return Container(
                          margin: const EdgeInsets.only(bottom: 6),
                          padding: const EdgeInsets.all(8),
                          decoration: BoxDecoration(
                            color: Colors.white,
                            borderRadius: BorderRadius.circular(6),
                            border: Border.all(color: Colors.grey[200]!),
                          ),
                          child: Text(
                            _messages[index],
                            style: const TextStyle(
                              fontFamily: 'monospace',
                              fontSize: 11,
                            ),
                          ),
                        );
                      },
                    ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildCard({
    required String title,
    required IconData icon,
    required List<Widget> children,
  }) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(16),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              children: [
                Icon(icon, size: 20),
                const SizedBox(width: 8),
                Text(
                  title,
                  style: const TextStyle(
                    fontSize: 16,
                    fontWeight: FontWeight.bold,
                  ),
                ),
              ],
            ),
            const Divider(),
            ...children,
          ],
        ),
      ),
    );
  }
}
