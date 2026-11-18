import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemoryPreKeyStore, InMemorySignalProtocolStore;

import '../store/signal_pre_key_store.dart';

/// Fully functional in-memory [SignalPreKeyStore] for use in unit tests.
class InMemoryPreKeyStore extends SignalPreKeyStore {
  final Map<int, PreKeyRecord> _store = <int, PreKeyRecord>{};
  int? _maxPreKeyId;

  @override
  Future<PreKeyRecord> loadPreKey(int preKeyId) async {
    final PreKeyRecord? record = _store[preKeyId];
    if (record == null) {
      throw InvalidKeyIdException('No pre-key found for id: $preKeyId');
    }
    return record;
  }

  @override
  Future<void> storePreKey(int preKeyId, PreKeyRecord record) async {
    _store[preKeyId] = record;
    if (_maxPreKeyId == null || preKeyId > _maxPreKeyId!) {
      _maxPreKeyId = preKeyId;
    }
  }

  @override
  Future<bool> containsPreKey(int preKeyId) async {
    return _store.containsKey(preKeyId);
  }

  @override
  Future<void> removePreKey(int preKeyId) async {
    _store.remove(preKeyId);
    if (_maxPreKeyId == preKeyId) {
      _maxPreKeyId = _store.isEmpty ? null : _store.keys.reduce((int a, int b) => a > b ? a : b);
    }
  }

  @override
  Future<int?> getLastPreKeyId() async => _maxPreKeyId;

  @override
  Future<int> countPreKeys() async => _store.length;
}
