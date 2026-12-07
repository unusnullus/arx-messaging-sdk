import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart' as rust;

import '../protocol/rust_signal_engine.dart';

/// AM-1809 — XEdDSA signatures by identity keys (group ledger entries, group
/// role statements, Nexo confirmations) on Rust libsignal.
///
/// These signatures are stored long term and verified by every client
/// version, so both engines must agree: the Phase 0 vectors
/// (`arx_signal_rust/test/xeddsa_test.dart`) pin that a signature from either
/// verifies on the other. XEdDSA signatures are randomised, so the same input
/// signs to different bytes each time.
abstract final class SignalIdentitySignatures {
  /// Signs [message] with the private half of [identityKeyPair], a serialized
  /// libsignal `IdentityKeyPair`. Returns the 64-byte signature.
  static Future<Uint8List> sign({required Uint8List identityKeyPair, required Uint8List message}) async {
    await RustSignalEngine.ensureInitialized();
    return rust.identitySign(identityKeyPair: identityKeyPair, message: message);
  }

  /// Signs [message] with a raw 32-byte Curve25519 [privateKey].
  static Future<Uint8List> signWithPrivateKey({required Uint8List privateKey, required Uint8List message}) async {
    await RustSignalEngine.ensureInitialized();
    return rust.privateKeySign(privateKey: privateKey, message: message);
  }

  /// Whether [signature] is [publicKey]'s signature of [message]. [publicKey]
  /// is the 33-byte serialized key (0x05 prefix). Runs on attacker-controlled
  /// input: a malformed key or signature is false, never a throw.
  static Future<bool> verify({required Uint8List publicKey, required Uint8List message, required Uint8List signature}) async {
    try {
      await RustSignalEngine.ensureInitialized();
      return rust.identityVerify(publicKey: publicKey, message: message, signature: signature);
    } catch (_) {
      return false;
    }
  }

  /// [verify] for callers that are synchronous. It runs in Rust, so the
  /// library must be loaded first (the app starts loading it when the messenger
  /// is created; see [RustSignalEngine.ensureInitialized]): before that it
  /// throws a [StateError] rather than answer for a signature it could not
  /// check. Once loaded, a malformed key or signature is false, never a throw.
  static bool verifySync({required Uint8List publicKey, required Uint8List message, required Uint8List signature}) {
    if (!rust.isArxSignalRustLoaded) {
      throw StateError('The Rust Signal library is not loaded: await RustSignalEngine.ensureInitialized() first');
    }
    try {
      return rust.identityVerify(publicKey: publicKey, message: message, signature: signature);
    } catch (_) {
      return false;
    }
  }
}
