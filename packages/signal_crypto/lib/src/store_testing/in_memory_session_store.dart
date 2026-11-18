import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySessionStore, InMemorySignalProtocolStore;

import '../store/signal_session_store.dart';

/// Fully functional in-memory [SignalSessionStore] for use in unit tests.
class InMemorySessionStore extends SignalSessionStore {
  final Map<String, SessionRecord> _store = <String, SessionRecord>{};

  @override
  Future<SessionRecord> loadSession(SignalProtocolAddress address) async {
    final SessionRecord? record = _store[address.toString()];
    if (record == null) {
      return SessionRecord();
    }
    return record;
  }

  @override
  Future<List<int>> getSubDeviceSessions(String name) async {
    final List<int> deviceIds = <int>[];
    for (final String key in _store.keys) {
      if (key.startsWith('$name:')) {
        final int? deviceId = int.tryParse(key.split(':').last);
        if (deviceId != null && deviceId != 1) {
          deviceIds.add(deviceId);
        }
      }
    }
    return deviceIds;
  }

  @override
  Future<void> storeSession(SignalProtocolAddress address, SessionRecord record) async {
    _store[address.toString()] = record;
  }

  @override
  Future<bool> containsSession(SignalProtocolAddress address) async {
    return _store.containsKey(address.toString());
  }

  @override
  Future<void> deleteSession(SignalProtocolAddress address) async {
    _store.remove(address.toString());
  }

  @override
  Future<void> deleteAllSessions(String name) async {
    _store.removeWhere((String key, SessionRecord _) => key.startsWith('$name:'));
  }
}
