import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemoryIdentityKeyStore, InMemorySignalProtocolStore;

import '../store/signal_identity_key_store.dart';

/// Fully functional in-memory [SignalIdentityKeyStore] for use in unit tests.
class InMemoryIdentityKeyStore extends SignalIdentityKeyStore {
  IdentityKeyPair _identityKeyPair;
  final int _localAddressId;
  final Map<String, IdentityKey> _trustedKeys = <String, IdentityKey>{};

  InMemoryIdentityKeyStore({required IdentityKeyPair identityKeyPair, required int localAddressId})
    : _identityKeyPair = identityKeyPair,
      _localAddressId = localAddressId;

  void setLocalIdentityKeyPair(IdentityKeyPair identityKeyPair) {
    _identityKeyPair = identityKeyPair;
  }

  @override
  Future<IdentityKeyPair> getIdentityKeyPair() async => _identityKeyPair;

  @override
  Future<int> getLocalRegistrationId() async => _localAddressId;

  @override
  Future<bool> saveIdentity(SignalProtocolAddress address, IdentityKey? identityKey) async {
    if (identityKey == null) {
      return false;
    }

    final String key = address.toString();
    final IdentityKey? existing = _trustedKeys[key];

    if (existing != null && existing == identityKey) {
      return false;
    }

    _trustedKeys[key] = identityKey;
    return true;
  }

  @override
  Future<bool> isTrustedIdentity(SignalProtocolAddress address, IdentityKey? identityKey, Direction direction) async {
    if (identityKey == null) {
      return false;
    }

    final IdentityKey? trusted = _trustedKeys[address.toString()];
    if (trusted == null) {
      return true;
    }

    return trusted == identityKey;
  }

  @override
  Future<IdentityKey?> getIdentity(SignalProtocolAddress address) async {
    return _trustedKeys[address.toString()];
  }

  @override
  Future<void> removeIdentity(SignalProtocolAddress address) async {
    _trustedKeys.remove(address.toString());
  }
}
