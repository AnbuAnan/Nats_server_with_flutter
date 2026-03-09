import 'dart:async';
import 'dart:convert';

import 'package:flutter/foundation.dart';
import 'package:path/path.dart';
import 'package:sqflite/sqflite.dart';

/// Stores location data locally when offline
class LocalStorageService {
  static Database? _database;
  static const String _tableName = 'pending_locations';

  void _log(String message) {
    debugPrint('[LocalStorage] $message');
  }

  Future<Database> get database async {
    if (_database != null) return _database!;
    _database = await _initDatabase();
    return _database!;
  }

  Future<Database> _initDatabase() async {
    _log('Initializing database...');
    try {
      final dbPath = await getDatabasesPath();
      final path = join(dbPath, 'nats_location.db');

      return await openDatabase(
        path,
        version: 1,
        onCreate: (db, version) async {
          _log('Creating database tables...');
          await db.execute('''
            CREATE TABLE $_tableName (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              topic TEXT NOT NULL,
              payload TEXT NOT NULL,
              timestamp INTEGER NOT NULL,
              retry_count INTEGER DEFAULT 0
            )
          ''');
          _log('Database tables created');
        },
      );
    } catch (e) {
      _log('ERROR: Failed to initialize database: $e');
      rethrow;
    }
  }

  /// Save location data for later sync
  Future<int> saveLocationData({
    required String topic,
    required Map<String, dynamic> data,
  }) async {
    final db = await database;
    final id = await db.insert(_tableName, {
      'topic': topic,
      'payload': jsonEncode(data),
      'timestamp': DateTime.now().millisecondsSinceEpoch,
      'retry_count': 0,
    });
    _log('Saved location data (id: $id) for topic: $topic');
    return id;
  }

  /// Get all pending location data
  Future<List<PendingLocation>> getPendingLocations() async {
    final db = await database;
    final results = await db.query(
      _tableName,
      orderBy: 'timestamp ASC',
    );
    _log('Found ${results.length} pending locations');
    return results.map((row) => PendingLocation.fromMap(row)).toList();
  }

  /// Get count of pending locations
  Future<int> getPendingCount() async {
    final db = await database;
    final result = await db.rawQuery('SELECT COUNT(*) as count FROM $_tableName');
    return result.first['count'] as int;
  }

  /// Delete a pending location after successful sync
  Future<void> deletePendingLocation(int id) async {
    final db = await database;
    await db.delete(_tableName, where: 'id = ?', whereArgs: [id]);
    _log('Deleted pending location (id: $id)');
  }

  /// Delete multiple pending locations
  Future<void> deletePendingLocations(List<int> ids) async {
    if (ids.isEmpty) return;
    final db = await database;
    final placeholders = ids.map((_) => '?').join(',');
    await db.delete(
      _tableName,
      where: 'id IN ($placeholders)',
      whereArgs: ids,
    );
    _log('Deleted ${ids.length} pending locations');
  }

  /// Increment retry count for failed syncs
  Future<void> incrementRetryCount(int id) async {
    final db = await database;
    await db.rawUpdate(
      'UPDATE $_tableName SET retry_count = retry_count + 1 WHERE id = ?',
      [id],
    );
  }

  /// Delete old failed records (retry_count > maxRetries)
  Future<int> cleanupFailedRecords({int maxRetries = 10}) async {
    final db = await database;
    final count = await db.delete(
      _tableName,
      where: 'retry_count > ?',
      whereArgs: [maxRetries],
    );
    if (count > 0) {
      _log('Cleaned up $count failed records');
    }
    return count;
  }

  /// Clear all pending data
  Future<void> clearAll() async {
    final db = await database;
    await db.delete(_tableName);
    _log('Cleared all pending locations');
  }

  Future<void> close() async {
    final db = await database;
    await db.close();
    _database = null;
    _log('Database closed');
  }
}

/// Model for pending location data
class PendingLocation {
  final int id;
  final String topic;
  final Map<String, dynamic> payload;
  final DateTime timestamp;
  final int retryCount;

  PendingLocation({
    required this.id,
    required this.topic,
    required this.payload,
    required this.timestamp,
    required this.retryCount,
  });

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