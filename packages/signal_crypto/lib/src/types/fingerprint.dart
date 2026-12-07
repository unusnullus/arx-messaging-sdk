import 'dart:typed_data';

import 'package:cryptography/dart.dart' show DartSha512;

import 'identity_key.dart';
import 'protobuf_lite.dart';

/// A Signal safety number for two identities (AM-1809): the algorithm and
/// output of the Dart libsignal client 0.7.4 `NumericFingerprintGenerator`,
/// which host code uses with its own stable identifiers.
class NumericFingerprintGenerator {
  NumericFingerprintGenerator(this._iterations);

  static const int _fingerprintVersion = 0;

  final int _iterations;

  Fingerprint createFor(
    int version,
    Uint8List localStableIdentifier,
    IdentityKey localIdentityKey,
    Uint8List remoteStableIdentifier,
    IdentityKey remoteIdentityKey,
  ) {
    final Uint8List local = _fingerprint(
      localStableIdentifier,
      localIdentityKey,
    );
    final Uint8List remote = _fingerprint(
      remoteStableIdentifier,
      remoteIdentityKey,
    );
    return Fingerprint._(
      DisplayableFingerprint._(local, remote),
      ScannableFingerprint._(version, local, remote),
    );
  }

  Uint8List _fingerprint(Uint8List stableIdentifier, IdentityKey identityKey) {
    final Uint8List publicKey = identityKey.serialize();
    const DartSha512 sha512 = DartSha512();
    List<int> hash = <int>[
      (_fingerprintVersion >> 8) & 0xff,
      _fingerprintVersion & 0xff,
      ...publicKey,
      ...stableIdentifier,
    ];
    for (int i = 0; i < _iterations; i++) {
      hash = sha512.hashSync(<int>[...hash, ...publicKey]).bytes;
    }
    return Uint8List.fromList(hash);
  }
}

class Fingerprint {
  Fingerprint._(this.displayableFingerprint, this.scannableFingerprint);

  final DisplayableFingerprint displayableFingerprint;
  final ScannableFingerprint scannableFingerprint;
}

/// The 60-digit text: each side's first 30 hash bytes as six 5-digit groups,
/// the lower side first.
class DisplayableFingerprint {
  DisplayableFingerprint._(Uint8List local, Uint8List remote)
    : localFingerprintNumbers = _digits(local),
      remoteFingerprintNumbers = _digits(remote);

  final String localFingerprintNumbers;
  final String remoteFingerprintNumbers;

  String getDisplayText() =>
      localFingerprintNumbers.compareTo(remoteFingerprintNumbers) <= 0
      ? localFingerprintNumbers + remoteFingerprintNumbers
      : remoteFingerprintNumbers + localFingerprintNumbers;

  static String _digits(Uint8List hash) {
    final StringBuffer out = StringBuffer();
    for (int offset = 0; offset < 30; offset += 5) {
      int value = 0;
      for (int i = 0; i < 5; i++) {
        value = value * 256 + hash[offset + i];
      }
      out.write((value % 100000).toString().padLeft(5, '0'));
    }
    return out.toString();
  }
}

/// The QR form: `CombinedFingerprints {version, local {content}, remote
/// {content}}`, each content the first 32 hash bytes.
class ScannableFingerprint {
  ScannableFingerprint._(int version, Uint8List local, Uint8List remote)
    : fingerprints =
          (ProtoWriter()
                ..writeUint32(1, version)
                ..writeBytes(
                  2,
                  (ProtoWriter()..writeBytes(1, local.sublist(0, 32)))
                      .toBytes(),
                )
                ..writeBytes(
                  3,
                  (ProtoWriter()..writeBytes(1, remote.sublist(0, 32)))
                      .toBytes(),
                ))
              .toBytes();

  final Uint8List fingerprints;
}
