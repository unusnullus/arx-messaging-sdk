import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySignedPreKeyStore, InMemorySignalProtocolStore;

import '../store/signal_signed_pre_key_store.dart';

/// Fully functional in-memory [SignalSignedPreKeyStore] for use in unit tests.
class InMemorySignedPreKeyStore extends SignalSignedPreKeyStore {
  final Map<int, SignedPreKeyRecord> _store = <int, SignedPreKeyRecord>{};

  @override
  Future<SignedPreKeyRecord> loadSignedPreKey(int signedPreKeyId) async {
    final SignedPreKeyRecord? record = _store[signedPreKeyId];
    if (record == null) {
      throw InvalidKeyIdException('No signed pre-key found for id: $signedPreKeyId');
    }
    return record;
  }

  @override
  Future<List<SignedPreKeyRecord>> loadSignedPreKeys() async {
    return _store.values.toList();
  }

  @override
  Future<void> storeSignedPreKey(int signedPreKeyId, SignedPreKeyRecord record) async {
    _store[signedPreKeyId] = record;
  }

  @override
  Future<bool> containsSignedPreKey(int signedPreKeyId) async {
    return _store.containsKey(signedPreKeyId);
  }

  @override
  Future<void> removeSignedPreKey(int signedPreKeyId) async {
    _store.remove(signedPreKeyId);
  }
}
