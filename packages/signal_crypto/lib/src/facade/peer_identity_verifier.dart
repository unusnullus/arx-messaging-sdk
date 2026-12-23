import 'package:signal_crypto/signal_types.dart';

import 'models/peer_device_binding.dart';

/// The host's answer about a peer identity key.
enum PeerIdentityDecision {
  /// Use the key; the host verified it.
  accept,

  /// Use the key although the host could not tie it to the peer's wallet.
  acceptUnverified,

  /// Do not use the key.
  refuse,

  /// The host cannot tell yet (for example it is offline). Ask again later.
  defer,
}

/// Where the judged key came from.
enum PeerIdentitySource { outboundBundle, inboundPreKeyMessage }

/// One question to the host: may a session with [address] use [identityKey]?
class PeerIdentityRequest {
  final SignalProtocolAddress address;
  final IdentityKey identityKey;

  /// The key currently pinned for [address], or null on first contact.
  final IdentityKey? pinnedIdentityKey;

  /// Set only for [PeerIdentitySource.outboundBundle], when the bundle carries one.
  final PeerDeviceBinding? binding;

  final PeerIdentitySource source;

  const PeerIdentityRequest({required this.address, required this.identityKey, required this.source, this.pinnedIdentityKey, this.binding});

  bool get isFirstContact => pinnedIdentityKey == null;

  /// True when accepting would replace a different pinned key.
  bool get replacesPinnedKey => pinnedIdentityKey != null && pinnedIdentityKey != identityKey;
}

/// A pinned peer identity was replaced after the host accepted the new key.
/// The session built on the old key is gone.
class PeerIdentityReplacement {
  final SignalProtocolAddress address;
  final IdentityKey previousIdentityKey;
  final IdentityKey identityKey;
  final PeerIdentitySource source;

  /// False when the host answered [PeerIdentityDecision.acceptUnverified].
  final bool verified;

  const PeerIdentityReplacement({
    required this.address,
    required this.previousIdentityKey,
    required this.identityKey,
    required this.source,
    required this.verified,
  });
}

/// The host's trust policy for peer identity keys (AM-5073, AM-5074).
///
/// Asked before every new session (first contact included) and before every
/// pinned key replacement. See `docs/identity-verification.md`.
abstract interface class PeerIdentityVerifier {
  /// Called with no SDK lock or transaction held, so it may do network I/O.
  /// It must not encrypt for, decrypt from or build a session with
  /// `request.address`. A thrown error counts as [PeerIdentityDecision.defer].
  Future<PeerIdentityDecision> judge(PeerIdentityRequest request);

  /// Called after a pinned key was replaced. Show the change notice and clear
  /// the peer's verified state here.
  void identityReplaced(PeerIdentityReplacement replacement);
}

/// The host's trust policy did not admit a peer identity key. Nothing was
/// pinned, no session changed and no prekey was consumed.
sealed class PeerIdentityException implements UntrustedIdentityException {
  const PeerIdentityException(this.address, this.key);

  final SignalProtocolAddress address;

  @override
  final IdentityKey key;

  @override
  String get name => address.getName();
}

/// The key was refused, or it replaces a pinned key and no verifier is set.
final class PeerIdentityRefusedException extends PeerIdentityException {
  const PeerIdentityRefusedException(super.address, super.key);

  @override
  String toString() => 'PeerIdentityRefusedException: peer identity refused';
}

/// The key could not be judged yet. Keep the input and try again.
final class PeerIdentityDeferredException extends PeerIdentityException {
  const PeerIdentityDeferredException(super.address, super.key);

  @override
  String toString() => 'PeerIdentityDeferredException: peer identity not yet verified';
}
