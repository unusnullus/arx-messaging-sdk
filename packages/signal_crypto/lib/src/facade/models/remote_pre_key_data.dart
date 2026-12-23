import 'peer_device_binding.dart';

export 'peer_device_binding.dart';

/// Pre-key data fetched from the server for a remote peer.
///
/// Contains plain String/int fields. Used by InternalSessionManager
/// to build a Signal session via PreKeyBundleBuilder.
class RemotePreKeyData {
  final String publicIdentityKey;
  final String publicSignedPreKey;
  final String signedPreKeySignature;
  final int signedPreKeyId;
  final String? publicOneTimePreKey;
  final int? oneTimePreKeyId;

  /// AM-1809 — the device's Kyber prekey (one-time or last-resort; the bundle
  /// does not say which), all three set or all three null. Base64 of the
  /// libsignal serialization and of the identity key's signature over it.
  final int? kyberPreKeyId;
  final String? publicKyberPreKey;
  final String? kyberPreKeySignature;

  /// AM-5073 — the device's wallet binding, when the bundle carries one.
  final PeerDeviceBinding? binding;

  const RemotePreKeyData({
    required this.publicIdentityKey,
    required this.publicSignedPreKey,
    required this.signedPreKeySignature,
    required this.signedPreKeyId,
    this.publicOneTimePreKey,
    this.oneTimePreKeyId,
    this.kyberPreKeyId,
    this.publicKyberPreKey,
    this.kyberPreKeySignature,
    this.binding,
  });

  bool get hasKyberPreKey => kyberPreKeyId != null && publicKyberPreKey != null && kyberPreKeySignature != null;
}
