import 'dart:convert';

/// A device's wallet binding as a prekey bundle carries it (AM-5073).
///
/// The SDK does not verify it: it hands it to the host's
/// `PeerIdentityVerifier`, which owns the wallet signature check.
class PeerDeviceBinding {
  /// Signature scheme, e.g. `eip712_v1`.
  final String scheme;

  /// The signed typed data, as JSON text.
  final String payload;

  /// The wallet's signature over [payload], as the server sent it.
  final String signature;

  const PeerDeviceBinding({required this.scheme, required this.payload, required this.signature});

  /// Reads the bundle's `binding` field. Returns null only when the field is
  /// absent or null. A field that is present but malformed yields empty parts,
  /// so the verifier sees an invalid binding rather than no binding.
  static PeerDeviceBinding? fromJson(Object? json) {
    if (json == null) return null;
    final Map<Object?, Object?> fields = json is Map ? json : const <Object?, Object?>{};
    final Object? scheme = fields['scheme'];
    final Object? payload = fields['payload'];
    final Object? signature = fields['signature'];
    return PeerDeviceBinding(
      scheme: scheme is String ? scheme : '',
      payload: payload is String ? payload : (payload == null ? '' : jsonEncode(payload)),
      signature: signature is String ? signature : '',
    );
  }

  @override
  String toString() => 'PeerDeviceBinding(scheme: $scheme)';
}
