class SessionStartKeys {
  final int signedPreKeyId;
  final int oneTimePreKeyId;

  final String publicIdentityKey;
  final String publicSignedPreKey;
  final String signedPreKeySignature;
  final String publicOneTimePreKey;

  SessionStartKeys({
    required this.signedPreKeyId,
    required this.oneTimePreKeyId,
    required this.publicIdentityKey,
    required this.publicSignedPreKey,
    required this.signedPreKeySignature,
    required this.publicOneTimePreKey,
  });
}
