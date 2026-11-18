import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySenderKeyStore;

import '../store/signal_sender_key_store.dart';

/// Fully functional in-memory [SignalSenderKeyStore] for use in unit tests.
///
/// Keyed by [SenderKeyName.serialize] so it mirrors the SQLite row addressing
/// exactly. Records are held by reference (matching [InMemorySessionStore]);
/// libsignal's `GroupCipher` re-stores after every ratchet step, so the
/// persisted state stays in sync.
class InMemorySenderKeyStore extends SignalSenderKeyStore {
  final Map<String, SenderKeyRecord> _store = <String, SenderKeyRecord>{};

  @override
  Future<SenderKeyRecord> loadSenderKey(SenderKeyName senderKeyName) async {
    final SenderKeyRecord? record = _store[senderKeyName.serialize()];
    if (record == null) {
      return SenderKeyRecord();
    }
    return record;
  }

  @override
  Future<void> storeSenderKey(SenderKeyName senderKeyName, SenderKeyRecord record) async {
    _store[senderKeyName.serialize()] = record;
  }

  @override
  Future<bool> containsSenderKey(SenderKeyName senderKeyName) async {
    return _store.containsKey(senderKeyName.serialize());
  }

  @override
  Future<void> deleteSenderKey(SenderKeyName senderKeyName) async {
    _store.remove(senderKeyName.serialize());
  }
}
