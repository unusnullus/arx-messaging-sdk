import 'dart:typed_data';

/// A durable decision about a replacement peer identity (PRD-298 R1).
enum IdentityChangeStatus { pending, rejected }

/// Immutable public-key snapshot shown to the user before a trust decision.
///
/// The revision identifies this observation, not a timestamp. Callers must pass
/// the original snapshot to the decision operation, never reload and silently
/// approve a newer candidate. Diagnostics deliberately omit addresses and keys.
class IdentityChange {
  final String peerId;
  final String revision;
  final IdentityChangeStatus status;
  final Uint8List localIdentityKey;
  final Uint8List trustedIdentityKey;
  final Uint8List candidateIdentityKey;

  IdentityChange({
    required this.peerId,
    required this.revision,
    required this.status,
    required Uint8List localIdentityKey,
    required Uint8List trustedIdentityKey,
    required Uint8List candidateIdentityKey,
  }) : localIdentityKey = Uint8List.fromList(localIdentityKey).asUnmodifiableView(),
       trustedIdentityKey = Uint8List.fromList(trustedIdentityKey).asUnmodifiableView(),
       candidateIdentityKey = Uint8List.fromList(candidateIdentityKey).asUnmodifiableView();

  @override
  String toString() => 'IdentityChange(status: ${status.name})';
}
