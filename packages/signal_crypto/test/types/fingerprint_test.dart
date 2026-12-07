import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_types.dart';
import 'package:test/test.dart';

/// AM-1809 — the safety number matches the Dart libsignal client 0.7.4
/// `NumericFingerprintGenerator` (vector produced with 0.7.4 before removal).
void main() {
  Uint8List seq(int start, int n) =>
      Uint8List.fromList(<int>[for (int i = 0; i < n; i++) (start + i) & 0xff]);

  test('display text and scannable bytes match 0.7.4', () {
    final IdentityKey alice = IdentityKey.fromBytes(
      Uint8List.fromList(<int>[5, ...seq(1, 32)]),
      0,
    );
    final IdentityKey bob = IdentityKey.fromBytes(
      Uint8List.fromList(<int>[5, ...seq(101, 32)]),
      0,
    );

    final Fingerprint f = NumericFingerprintGenerator(5200).createFor(
      1,
      Uint8List.fromList(utf8.encode('alice')),
      alice,
      Uint8List.fromList(utf8.encode('bob')),
      bob,
    );

    expect(
      f.displayableFingerprint.getDisplayText(),
      '045974222555858199590250374470377449382424009468832749813021',
    );
    expect(
      base64Encode(f.scannableFingerprint.fingerprints),
      'CAESIgogjP/kxrWrfzRPUV1TZg6Sg7EAkFdnJVKch0diYJPGcfoaIgog4skjOVB6dNYHoLLe+MUJlgN0SONWKbg8ygCWgKQdnGQ=',
    );
  });
}
