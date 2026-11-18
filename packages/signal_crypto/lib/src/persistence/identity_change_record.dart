import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';
import 'package:signal_crypto/src/facade/models/identity_change.dart';

/// Shared on-disk decision format and validation for native and browser stores.
abstract final class IdentityChangeRecord {
  static IdentityChange decode(Uint8List bytes, String peerId) {
    try {
      final Map<String, dynamic> data = jsonDecode(utf8.decode(bytes)) as Map<String, dynamic>;
      if (data['version'] is! int || data['version'] != 1 || data['peerId'] != peerId) {
        throw const FormatException();
      }
      final String revision = data['revision'] as String;
      if (base64Url.decode(revision).length != 32) {
        throw const FormatException();
      }
      return IdentityChange(
        peerId: peerId,
        revision: revision,
        status: IdentityChangeStatus.values.byName(data['status'] as String),
        localIdentityKey: decodePublicKey(data['local'] as String),
        trustedIdentityKey: decodePublicKey(data['trusted'] as String),
        candidateIdentityKey: decodePublicKey(data['candidate'] as String),
      );
    } catch (_) {
      // Do not attach JSON, a FormatException.source, or a key to diagnostics.
      // Unknown/corrupt state is never silently discarded as "no decision".
      throw const FormatException('Invalid identity decision record');
    }
  }

  static Uint8List encode(IdentityChange change) {
    return Uint8List.fromList(
      utf8.encode(
        jsonEncode(<String, Object>{
          'version': 1,
          'peerId': change.peerId,
          'revision': change.revision,
          'status': change.status.name,
          'local': base64Encode(change.localIdentityKey),
          'trusted': base64Encode(change.trustedIdentityKey),
          'candidate': base64Encode(change.candidateIdentityKey),
        }),
      ),
    );
  }

  static Uint8List localIdentity(Uint8List pair) {
    try {
      return IdentityKeyPair.fromSerialized(pair).getPublicKey().serialize();
    } catch (_) {
      throw const FormatException('Invalid local identity record');
    }
  }

  static Uint8List decodePublicKey(String encoded) {
    return validatePublicKey(base64Decode(encoded));
  }

  static Uint8List validatePublicKey(Uint8List bytes) {
    try {
      final Uint8List canonical = IdentityKey.fromBytes(bytes, 0).serialize();
      if (!sameBytes(bytes, canonical)) {
        throw const FormatException();
      }
      return canonical;
    } catch (_) {
      throw const FormatException('Invalid public identity record');
    }
  }

  static void validatePeerId(String peerId) {
    if (peerId.isEmpty || peerId == '__local__') {
      throw ArgumentError('A remote device address is required');
    }
  }

  static bool sameSnapshot(IdentityChange a, IdentityChange b) =>
      a.peerId == b.peerId &&
      a.revision == b.revision &&
      a.status == b.status &&
      sameBytes(a.localIdentityKey, b.localIdentityKey) &&
      sameBytes(a.trustedIdentityKey, b.trustedIdentityKey) &&
      sameBytes(a.candidateIdentityKey, b.candidateIdentityKey);

  // These are public keys, not secret-dependent comparisons.
  static bool sameBytes(Uint8List a, Uint8List b) {
    if (a.length != b.length) {
      return false;
    }
    for (int i = 0; i < a.length; i++) {
      if (a[i] != b[i]) {
        return false;
      }
    }
    return true;
  }
}
