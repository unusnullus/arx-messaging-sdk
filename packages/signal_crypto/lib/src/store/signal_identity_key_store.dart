import 'package:signal_crypto/signal_types.dart';

/// Abstract identity key store.
///
/// Provides the local identity key pair, registration ID, and remote
/// identity persistence / trust verification.
abstract class SignalIdentityKeyStore {
  Future<IdentityKeyPair> getIdentityKeyPair();

  Future<int> getLocalRegistrationId();

  Future<bool> saveIdentity(SignalProtocolAddress address, IdentityKey? identityKey);

  Future<bool> isTrustedIdentity(SignalProtocolAddress address, IdentityKey? identityKey, Direction direction);

  Future<IdentityKey?> getIdentity(SignalProtocolAddress address);

  /// Removes the stored identity key for [address] (if any).
  ///
  /// Used by session-reset / peer-restored flows so that the next inbound
  /// PreKey message from the peer goes through the TOFU branch of
  /// [isTrustedIdentity] (`trusted == null` → `true`) instead of failing
  /// the trust check with a stale key.
  ///
  /// No-op if no identity is stored for the address.
  Future<void> removeIdentity(SignalProtocolAddress address);
}
