import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart' as rust;
import 'package:signal_crypto/signal_types.dart';

import '../keys/signal_pre_key_bundle.dart';
import '../protocol/rust_signal_engine.dart';
import '../store/signal_protocol_store.dart';

/// Test helpers: synchronous key generation on Rust libsignal, for test setup
/// that cannot await. The Rust library must be loaded first: call
/// `await RustSignalEngine.ensureInitialized()` (or [ensureSignalRustLoaded])
/// in a `setUpAll`. Production code uses `SignalKeyGenerator`, which loads the
/// library itself.

/// Loads the Rust Signal library once per isolate; use as `setUpAll(ensureSignalRustLoaded)`.
Future<void> ensureSignalRustLoaded() => RustSignalEngine.ensureInitialized();

/// A new identity key pair.
IdentityKeyPair generateIdentityKeyPair() => IdentityKeyPair.fromSerialized(rust.generateIdentityKeyPair().keyPair);

/// A registration id in libsignal's 14-bit range. [extendedRange] is accepted
/// for source compatibility and ignored.
int generateRegistrationId(bool extendedRange) => rust.generateRegistrationId();

/// [count] one-time prekeys with ids `start..start+count`.
List<PreKeyRecord> generatePreKeys(int start, int count) => <PreKeyRecord>[
  for (final rust.GeneratedKey key in rust.generatePreKeys(startId: start, count: count)) PreKeyRecord.fromBuffer(key.record),
];

/// A signed Kyber prekey signed by [identityKeyPair]: the record its owner
/// stores and the public part a bundle serves.
({Uint8List record, SignalKyberPreKey public}) generateKyberPreKey(IdentityKeyPair identityKeyPair, int id) {
  final rust.GeneratedKey key = rust.generateKyberPreKeys(identityKeyPair: identityKeyPair.serialize(), startId: id, count: 1).single;
  return (
    record: Uint8List.fromList(key.record),
    public: SignalKyberPreKey(id: key.id, publicKey: key.publicKey, signature: key.signature),
  );
}

/// The last-resort Kyber prekey of [store], generated and stored on first use.
Future<SignalKyberPreKey> publishKyberPreKey(SignalProtocolStore store) async {
  final List<int> ids = await store.kyberLastResortPreKeyIds();
  if (ids.isNotEmpty) {
    final rust.KeyRecordInfo info = rust.kyberPreKeyRecordInfo(record: (await store.loadKyberPreKey(ids.last))!);
    return SignalKyberPreKey(id: info.id, publicKey: info.publicKey, signature: info.signature);
  }
  final ({Uint8List record, SignalKyberPreKey public}) key = generateKyberPreKey(await store.getIdentityKeyPair(), 1);
  await store.storeKyberPreKey(key.public.id, key.record, lastResort: true);
  return key.public;
}

/// [bundle] with [kyberPreKey]: what a session is started from (AM-5076).
SignalPreKeyBundle withKyberPreKey(PreKeyBundle bundle, SignalKyberPreKey kyberPreKey) => SignalPreKeyBundle(
  registrationId: bundle.getRegistrationId(),
  deviceId: bundle.getDeviceId(),
  preKeyId: bundle.getPreKeyId(),
  preKey: bundle.getPreKey(),
  signedPreKeyId: bundle.getSignedPreKeyId(),
  signedPreKey: bundle.getSignedPreKey()!,
  signedPreKeySignature: bundle.getSignedPreKeySignature()!,
  identityKey: bundle.getIdentityKey(),
  kyberPreKey: kyberPreKey,
);

/// A signed prekey signed by [identityKeyPair].
SignedPreKeyRecord generateSignedPreKey(IdentityKeyPair identityKeyPair, int signedPreKeyId) {
  final rust.GeneratedKey key = rust.generateSignedPreKey(identityKeyPair: identityKeyPair.serialize(), id: signedPreKeyId);
  return SignedPreKeyRecord.fromSerialized(Uint8List.fromList(key.record));
}
