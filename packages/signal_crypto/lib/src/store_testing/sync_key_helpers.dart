import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart' as rust;
import 'package:signal_crypto/signal_types.dart';

import '../protocol/rust_signal_engine.dart';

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

/// A signed prekey signed by [identityKeyPair].
SignedPreKeyRecord generateSignedPreKey(IdentityKeyPair identityKeyPair, int signedPreKeyId) {
  final rust.GeneratedKey key = rust.generateSignedPreKey(identityKeyPair: identityKeyPair.serialize(), id: signedPreKeyId);
  return SignedPreKeyRecord.fromSerialized(Uint8List.fromList(key.record));
}
