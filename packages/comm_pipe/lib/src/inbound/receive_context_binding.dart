import 'dart:convert';
import 'dart:typed_data';

import 'package:crypto/crypto.dart' show Digest, sha256;

/// Immutable comparison data for the proposed receive-recovery boundary.
///
/// This value is NOT an authenticated receipt or proof of persistence. Its
/// caller must obtain the identity pin and revision inside the authenticated
/// operation, then recheck generation/trust before replay. A public constructor
/// cannot establish that caller-supplied metadata is true (AM-3230).
///
/// No delivery/event ID is accepted: it is an untrusted transport alias.
/// No plaintext, ciphertext, public identity or pin is retained by this value.
final class ReceiveContextBinding {
  static const int version = 1;

  /// Bounds for this primitive, not production decoder/admission budgets.
  static const int maxTextBytes = 1024;
  static const int maxIdentityBytes = 4096;
  static const int maxDeviceId = 0x7fffffff;

  /// Domain-separated digest of the exact decoded ciphertext bytes.
  final String ciphertextDigest;

  /// Candidate lookup key, scoped to account generation and local identity.
  ///
  /// Sender, device, trust and routing are intentionally excluded. A changed
  /// outer envelope must find the same candidate and fail [requireMatches],
  /// rather than avoid replay detection by selecting a different namespace.
  /// A lookup hit alone NEVER authorizes content exposure or application.
  final String replayKey;

  /// Complete context digest. Includes [replayKey] and every supplied field.
  final String contextDigest;

  const ReceiveContextBinding._(this.ciphertextDigest, this.replayKey, this.contextDigest);

  /// Binds already-decoded bytes; base64 spelling and JSON serialization are
  /// outside the digest. Strings are exact, bounded, well-formed UTF-8, with no
  /// trimming/case folding. The adapter must supply the canonical sender/device
  /// actually used for authentication, never an unchecked transport claim.
  ///
  /// Public identity/pin bytes are opaque to comm_pipe, which cannot validate
  /// their cryptographic format. [trustRevision] is an opaque policy token,
  /// not a counter or a claim of user verification: TOFU remains unverified.
  /// Production ciphertext/retention limits and supported protocol routes are
  /// admission-policy work in AM-3232/3233.
  factory ReceiveContextBinding.fromCiphertext({
    required String accountGeneration,
    required Uint8List localIdentity,
    required String senderAddr,
    required int senderDeviceId,
    required Uint8List identityPin,
    required String trustRevision,
    required String eventType,
    required String routingDiscriminator,
    required Uint8List ciphertext,
  }) {
    final List<int> generation = _text(accountGeneration);
    final List<int> sender = _text(senderAddr);
    final List<int> type = _text(eventType);
    final List<int> route = _text(routingDiscriminator);
    final List<int> revision = _text(trustRevision);
    if (localIdentity.isEmpty ||
        localIdentity.length > maxIdentityBytes ||
        identityPin.isEmpty ||
        identityPin.length > maxIdentityBytes ||
        ciphertext.isEmpty ||
        ciphertext.length > 0xffffffff ||
        senderDeviceId < 0 ||
        senderDeviceId > maxDeviceId) {
      throw const ReceiveContextBindingInvalid();
    }

    // Synchronous hashing retains only digests. No caller-owned byte buffer is
    // kept, and no await lets a caller mutate one between the two bindings.
    final Digest cipher = _tupleDigest('arx.receive.ciphertext.v1', <List<int>>[ciphertext]);
    final Digest replay = _tupleDigest('arx.receive.replay.v1', <List<int>>[generation, localIdentity, cipher.bytes]);
    final Digest context = _tupleDigest('arx.receive.context.v1', <List<int>>[
      replay.bytes,
      sender,
      utf8.encode(senderDeviceId.toString()),
      identityPin,
      revision,
      type,
      route,
    ]);
    return ReceiveContextBinding._(cipher.toString(), replay.toString(), context.toString());
  }

  /// Check a candidate's complete binding before reuse. This compares data;
  /// it cannot authenticate either value or replace live policy/epoch checks.
  void requireMatches(ReceiveContextBinding expected) {
    if (contextDigest != expected.contextDigest) {
      throw const ReceiveContextMismatch();
    }
  }

  // Do not turn receipt metadata into logs through an implicit interpolation.
  @override
  String toString() => 'ReceiveContextBinding(v1, redacted)';

  static List<int> _text(String value) {
    // Bound before encoding, and reject isolated UTF-16 surrogates: Dart's
    // replacement encoding would otherwise collapse distinct malformed inputs.
    if (value.isEmpty || value.length > maxTextBytes) {
      throw const ReceiveContextBindingInvalid();
    }
    final List<int> bytes = utf8.encode(value);
    if (bytes.length > maxTextBytes || utf8.decode(bytes) != value) {
      throw const ReceiveContextBindingInvalid();
    }
    return bytes;
  }

  /// v1: UTF-8 domain, NUL, then each field's uint32 big-endian byte length
  /// followed by its exact bytes. The device ID uses canonical unsigned
  /// decimal UTF-8 within the cross-VM/browser-safe range checked above.
  static Digest _tupleDigest(String domain, List<List<int>> fields) {
    final _DigestResult result = _DigestResult();
    final ByteConversionSink sink = sha256.startChunkedConversion(result);
    sink.add(utf8.encode(domain));
    sink.add(const <int>[0]);
    for (final List<int> field in fields) {
      final ByteData length = ByteData(4)..setUint32(0, field.length);
      sink.add(length.buffer.asUint8List());
      sink.add(field);
    }
    sink.close();
    return result.value!;
  }
}

final class _DigestResult implements Sink<Digest> {
  Digest? value;

  @override
  void add(Digest data) => value = data;

  @override
  void close() {}
}

/// Fixed diagnostics: no identity, ciphertext, digest or user value is exposed.
final class ReceiveContextBindingInvalid implements Exception {
  const ReceiveContextBindingInvalid();

  @override
  String toString() => 'Invalid receive context binding.';
}

final class ReceiveContextMismatch implements Exception {
  const ReceiveContextMismatch();

  @override
  String toString() => 'Receive context binding mismatch.';
}
