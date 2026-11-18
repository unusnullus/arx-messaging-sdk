import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

import 'key_generator.dart';

class RegistrationKeys {
  final IdentityKeyPair identityKeyPair;
  final SignedPreKeyRecord signedPreKeyRecord;
  final List<PreKeyRecord> oneTimePreKeys;

  /// AM-1809 — present when the device registers as Kyber-capable.
  final GeneratedKyberPreKey? kyberLastResortPreKey;

  RegistrationKeys({
    required this.identityKeyPair,
    required this.signedPreKeyRecord,
    required this.oneTimePreKeys,
    this.kyberLastResortPreKey,
  });

  Uint8List get publicIdentityKey => identityKeyPair.getPublicKey().serialize();

  Uint8List get publicSignedPreKey => signedPreKeyRecord.getKeyPair().publicKey.serialize();

  Uint8List get signedPreKeySignature => signedPreKeyRecord.signature;

  int get signedPreKeyId => signedPreKeyRecord.id;
}
