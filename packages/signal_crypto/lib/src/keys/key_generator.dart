import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart' as rust;
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' as signal;

import '../constants.dart';
import '../protocol/rust_signal_engine.dart';
import 'registration_keys.dart';

/// A freshly generated Kyber prekey: the libsignal `KyberPreKeyRecord` to
/// store, and the public key and signature to upload.
class GeneratedKyberPreKey {
  final int id;
  final Uint8List record;
  final Uint8List publicKey;
  final Uint8List signature;

  const GeneratedKyberPreKey({required this.id, required this.record, required this.publicKey, required this.signature});
}

/// Generates Signal key material on Rust libsignal (AM-1809). The records are
/// the same serialization libsignal_protocol_dart 0.7.4 wrote, so they are
/// returned as its record types, which the stores take through Phase 1.
class SignalKeyGenerator {
  Future<signal.IdentityKeyPair> generateIdentityKeyPair() async {
    await RustSignalEngine.ensureInitialized();
    final rust.GeneratedIdentity identity = rust.generateIdentityKeyPair();
    return signal.IdentityKeyPair.fromSerialized(identity.keyPair);
  }

  Future<signal.SignedPreKeyRecord> generateSignedPreKey(signal.IdentityKeyPair identityKeyPair, int signedPreKeyId) async {
    await RustSignalEngine.ensureInitialized();
    final rust.GeneratedKey key = rust.generateSignedPreKey(identityKeyPair: identityKeyPair.serialize(), id: signedPreKeyId);
    return signal.SignedPreKeyRecord.fromSerialized(key.record);
  }

  Future<List<signal.PreKeyRecord>> generatePreKeys(int startId, int count) async {
    await RustSignalEngine.ensureInitialized();
    final List<rust.GeneratedKey> keys = rust.generatePreKeys(startId: startId, count: count);
    return <signal.PreKeyRecord>[for (final rust.GeneratedKey key in keys) signal.PreKeyRecord.fromBuffer(key.record)];
  }

  /// [count] signed Kyber1024 prekeys with ids `startId..startId+count`. The
  /// last-resort key is one of these (count = 1); which is which is the
  /// caller's bookkeeping.
  Future<List<GeneratedKyberPreKey>> generateKyberPreKeys(signal.IdentityKeyPair identityKeyPair, int startId, int count) async {
    await RustSignalEngine.ensureInitialized();
    final List<rust.GeneratedKey> keys = rust.generateKyberPreKeys(
      identityKeyPair: identityKeyPair.serialize(),
      startId: startId,
      count: count,
    );
    return <GeneratedKyberPreKey>[
      for (final rust.GeneratedKey key in keys)
        GeneratedKyberPreKey(id: key.id, record: key.record, publicKey: key.publicKey, signature: key.signature),
    ];
  }

  /// Keys for a new registration. With [kyberLastResortPreKeyId] the set
  /// includes a Kyber last-resort prekey, which makes the device
  /// Kyber-capable (PQXDH).
  Future<RegistrationKeys> generateRegistrationKeys({
    int signedPreKeyId = kSignalSignedPreKeyId,
    int preKeyCount = kSignalInitialPrekeysAmount,
    int? kyberLastResortPreKeyId,
  }) async {
    final signal.IdentityKeyPair identityKeyPair = await generateIdentityKeyPair();
    final signal.SignedPreKeyRecord signedPreKeyRecord = await generateSignedPreKey(identityKeyPair, signedPreKeyId);
    final List<signal.PreKeyRecord> preKeys = await generatePreKeys(0, preKeyCount);
    final GeneratedKyberPreKey? lastResort = kyberLastResortPreKeyId == null
        ? null
        : (await generateKyberPreKeys(identityKeyPair, kyberLastResortPreKeyId, 1)).single;
    return RegistrationKeys(
      identityKeyPair: identityKeyPair,
      signedPreKeyRecord: signedPreKeyRecord,
      oneTimePreKeys: preKeys,
      kyberLastResortPreKey: lastResort,
    );
  }
}
