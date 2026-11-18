import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

/// Abstract identity key store that wraps [IdentityKeyStore] from libsignal.
///
/// Provides the local identity key pair, registration ID, and remote
/// identity persistence / trust verification.
abstract class SignalIdentityKeyStore extends IdentityKeyStore {
  @override
  Future<IdentityKeyPair> getIdentityKeyPair();

  @override
  Future<int> getLocalRegistrationId();

  @override
  Future<bool> saveIdentity(SignalProtocolAddress address, IdentityKey? identityKey);

  @override
  Future<bool> isTrustedIdentity(SignalProtocolAddress address, IdentityKey? identityKey, Direction direction);

  @override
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
