import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide
        InMemoryIdentityKeyStore,
        InMemoryPreKeyStore,
        InMemorySessionStore,
        InMemorySignedPreKeyStore,
        InMemorySignalProtocolStore,
        SignalProtocolStore;

import '../store/signal_protocol_store.dart';
import 'in_memory_identity_key_store.dart';
import 'in_memory_pre_key_store.dart';
import 'in_memory_session_store.dart';
import 'in_memory_signed_pre_key_store.dart';

/// Aggregate in-memory [SignalProtocolStore] that delegates to individual
/// in-memory stores. Suitable for unit tests that require a full store bundle.
class InMemoryProtocolStore extends SignalProtocolStore {
  final InMemoryIdentityKeyStore _identityKeyStore;
  final InMemoryPreKeyStore _preKeyStore;
  final InMemorySignedPreKeyStore _signedPreKeyStore;
  final InMemorySessionStore _sessionStore;

  InMemoryProtocolStore({required IdentityKeyPair identityKeyPair, required int localAddressId})
    : _identityKeyStore = InMemoryIdentityKeyStore(identityKeyPair: identityKeyPair, localAddressId: localAddressId),
      _preKeyStore = InMemoryPreKeyStore(),
      _signedPreKeyStore = InMemorySignedPreKeyStore(),
      _sessionStore = InMemorySessionStore();

  // --- IdentityKeyStore ---

  @override
  Future<IdentityKeyPair> getIdentityKeyPair() => _identityKeyStore.getIdentityKeyPair();

  @override
  Future<int> getLocalRegistrationId() => _identityKeyStore.getLocalRegistrationId();

  @override
  Future<bool> saveIdentity(SignalProtocolAddress address, IdentityKey? identityKey) =>
      _identityKeyStore.saveIdentity(address, identityKey);

  @override
  Future<bool> isTrustedIdentity(SignalProtocolAddress address, IdentityKey? identityKey, Direction direction) =>
      _identityKeyStore.isTrustedIdentity(address, identityKey, direction);

  @override
  Future<IdentityKey?> getIdentity(SignalProtocolAddress address) => _identityKeyStore.getIdentity(address);

  @override
  Future<void> removeIdentity(SignalProtocolAddress address) => _identityKeyStore.removeIdentity(address);

  @override
  Future<void> setLocalIdentityKeyPair(IdentityKeyPair identityKeyPair) async {
    _identityKeyStore.setLocalIdentityKeyPair(identityKeyPair);
  }

  // --- PreKeyStore ---

  @override
  Future<PreKeyRecord> loadPreKey(int preKeyId) => _preKeyStore.loadPreKey(preKeyId);

  @override
  Future<void> storePreKey(int preKeyId, PreKeyRecord record) => _preKeyStore.storePreKey(preKeyId, record);

  @override
  Future<bool> containsPreKey(int preKeyId) => _preKeyStore.containsPreKey(preKeyId);

  @override
  Future<void> removePreKey(int preKeyId) => _preKeyStore.removePreKey(preKeyId);

  @override
  Future<int?> getLastPreKeyId() => _preKeyStore.getLastPreKeyId();

  @override
  Future<int> countPreKeys() => _preKeyStore.countPreKeys();

  // --- SignedPreKeyStore ---

  @override
  Future<SignedPreKeyRecord> loadSignedPreKey(int signedPreKeyId) => _signedPreKeyStore.loadSignedPreKey(signedPreKeyId);

  @override
  Future<List<SignedPreKeyRecord>> loadSignedPreKeys() => _signedPreKeyStore.loadSignedPreKeys();

  @override
  Future<void> storeSignedPreKey(int signedPreKeyId, SignedPreKeyRecord record) =>
      _signedPreKeyStore.storeSignedPreKey(signedPreKeyId, record);

  @override
  Future<bool> containsSignedPreKey(int signedPreKeyId) => _signedPreKeyStore.containsSignedPreKey(signedPreKeyId);

  @override
  Future<void> removeSignedPreKey(int signedPreKeyId) => _signedPreKeyStore.removeSignedPreKey(signedPreKeyId);

  // --- SessionStore ---

  @override
  Future<SessionRecord> loadSession(SignalProtocolAddress address) => _sessionStore.loadSession(address);

  @override
  Future<List<int>> getSubDeviceSessions(String name) => _sessionStore.getSubDeviceSessions(name);

  @override
  Future<void> storeSession(SignalProtocolAddress address, SessionRecord record) => _sessionStore.storeSession(address, record);

  @override
  Future<bool> containsSession(SignalProtocolAddress address) => _sessionStore.containsSession(address);

  @override
  Future<void> deleteSession(SignalProtocolAddress address) => _sessionStore.deleteSession(address);

  @override
  Future<void> deleteAllSessions(String name) => _sessionStore.deleteAllSessions(name);

  // --- AM-1809: Kyber prekeys ---
  //
  // Sessions use the typed defaults ([loadSessionBytes] / [storeSessionBytes]
  // through [SessionRecord], which keeps unknown protobuf fields).

  final Map<int, Uint8List> _kyberPreKeys = <int, Uint8List>{};
  final Map<int, Uint8List> _kyberLastResort = <int, Uint8List>{};

  @override
  Future<Uint8List?> loadKyberPreKey(int kyberPreKeyId) async => _kyberPreKeys[kyberPreKeyId] ?? _kyberLastResort[kyberPreKeyId];

  @override
  Future<void> storeKyberPreKey(int kyberPreKeyId, Uint8List record, {required bool lastResort}) async {
    (lastResort ? _kyberLastResort : _kyberPreKeys)[kyberPreKeyId] = record;
  }

  @override
  Future<void> markKyberPreKeyUsed(int kyberPreKeyId) async {
    _kyberPreKeys.remove(kyberPreKeyId);
  }

  @override
  Future<int> countKyberPreKeys() async => _kyberPreKeys.length;

  @override
  Future<int?> getLastKyberPreKeyId() async {
    final List<int> ids = <int>[..._kyberPreKeys.keys, ..._kyberLastResort.keys]..sort();
    return ids.isEmpty ? null : ids.last;
  }

  @override
  Future<List<int>> kyberLastResortPreKeyIds() async => _kyberLastResort.keys.toList()..sort();

  @override
  Future<void> removeKyberLastResortPreKey(int kyberPreKeyId) async {
    _kyberLastResort.remove(kyberPreKeyId);
  }
}
