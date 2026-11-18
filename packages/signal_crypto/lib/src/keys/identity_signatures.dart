import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart' as rust;
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' show Curve;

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

  /// [verify] for callers that are synchronous. It runs in Rust once the
  /// library is loaded (the app starts loading it when the messenger is
  /// created; see [RustSignalEngine.ensureInitialized]). Before that it runs
  /// on libsignal_protocol_dart, which decides the same way; that fallback
  /// goes when the Dart library does (Phase 2).
  static bool verifySync({required Uint8List publicKey, required Uint8List message, required Uint8List signature}) {
    try {
      if (rust.isArxSignalRustLoaded) {
        return rust.identityVerify(publicKey: publicKey, message: message, signature: signature);
      }
      // libsignal_protocol_dart 0.7.4 clears the top bit of signature[63] in
      // the buffer it is given, so it gets a copy: the caller's bytes may be
      // verified again, or stored.
      return Curve.verifySignature(Curve.decodePoint(publicKey, 0), message, Uint8List.fromList(signature));
    } catch (_) {
      return false;
    }
  }
}
