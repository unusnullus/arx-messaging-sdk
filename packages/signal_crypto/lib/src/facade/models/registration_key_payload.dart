/// Opaque container for registration key material.
///
/// All fields are plain String/int suitable for JSON serialization.
/// The adapter layer maps these to server API fields without
/// understanding the cryptographic content.
class RegistrationKeyPayload {
  final String publicIdentityKey;
  final String publicSignedPreKey;
  final String signedPreKeySignature;
  final int signedPreKeyId;
  final List<OneTimePreKeyEntry> oneTimePreKeys;

  /// AM-1809 — present when the device registers as Kyber-capable (PQXDH).
  final KyberPreKeyEntry? kyberLastResortPreKey;

  const RegistrationKeyPayload({
    required this.publicIdentityKey,
    required this.publicSignedPreKey,
    required this.signedPreKeySignature,
    required this.signedPreKeyId,
    required this.oneTimePreKeys,
    this.kyberLastResortPreKey,
  });

  /// The same keys without the Kyber last-resort key: what to commit when the
  /// server did not take it (a backend that predates Kyber prekeys). The
  /// device then registers without Kyber keys: no new session can be started
  /// with it until a later signed-prekey rotation publishes one.
  RegistrationKeyPayload withoutKyberLastResortPreKey() => RegistrationKeyPayload(
    publicIdentityKey: publicIdentityKey,
    publicSignedPreKey: publicSignedPreKey,
    signedPreKeySignature: signedPreKeySignature,
    signedPreKeyId: signedPreKeyId,
    oneTimePreKeys: oneTimePreKeys,
  );
}

/// A single one-time pre-key entry (id + base64-encoded public key).
class OneTimePreKeyEntry {
  final int id;
  final String publicKey;

  const OneTimePreKeyEntry({required this.id, required this.publicKey});
}

/// A signed Kyber prekey as the backend takes it (AM-1809): `key` is base64 of
/// libsignal's serialization (type byte + 1,568 bytes, 2,092 characters) and
/// `signature` base64 of the identity key's 64-byte signature (88 characters).
class KyberPreKeyEntry {
  final int id;
  final String publicKey;
  final String signature;

  const KyberPreKeyEntry({required this.id, required this.publicKey, required this.signature});

  Map<String, Object> toJson() => <String, Object>{'id': id, 'key': publicKey, 'signature': signature};
}
