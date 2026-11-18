import 'dart:io';
import 'dart:typed_data';

import 'package:cryptography/cryptography.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

import 'aes_gcm_cross_vectors.dart';

/// Pins kCrossVectors to the Dart path, so the native ciphers that carry the
/// same table are proven byte-identical to it. AES_GCM_VECTORS_PRINT=1 prints
/// the rows instead of comparing (to regenerate the table).
void main() {
  final bool printRows = Platform.environment['AES_GCM_VECTORS_PRINT'] == '1';
  final bool large = Platform.environment['AES_GCM_LARGE_VECTORS'] == '1';
  late Directory dir;

  setUp(() => dir = Directory.systemTemp.createTempSync('aes_gcm_vectors_'));
  tearDown(() => dir.deleteSync(recursive: true));

  test('SplitMix64 bytes match the reference outputs', () {
    // splitmix64(0): 0xe220a8397b1dcdaf, 0x6e789e6aa1b965f4 (little-endian here).
    expect(toHex(deterministicBytes(0, 16)), 'afcd1d7b39a820e2f465b9a16a9e786e');
    expect(toHex(deterministicBytes(0, 3)), 'afcd1d');
  });

  for (int i = 0; i < kCrossVectors.length; i++) {
    final CrossVector vector = kCrossVectors[i];
    test(
      'Dart AES-GCM output for ${vector.size} bytes matches the shared row',
      () async {
        final Uint8List key = deterministicBytes(keySeed(i), 32);
        final Uint8List iv = deterministicBytes(ivSeed(i), 12);
        final File plain = File('${dir.path}/plain')..writeAsBytesSync(deterministicBytes(plaintextSeed(i), vector.size));
        final String sealedPath = '${dir.path}/sealed';
        final String openedPath = '${dir.path}/opened';
        final AesGcmEncryptionService dart = AesGcmEncryptionService();

        final SymmetricEncryptionResult sealed = await dart.encryptFile(plain, sealedPath, key, iv);
        final Uint8List ciphertext = File(sealedPath).readAsBytesSync();
        final String digest = toHex((await Sha256().hash(ciphertext)).bytes);
        final File opened = await dart.decryptFile(File(sealedPath), openedPath, key, iv, sealed.authTag);

        expect(ciphertext.length, vector.size);
        expect(opened.readAsBytesSync(), plain.readAsBytesSync());
        if (printRows) {
          // ignore: avoid_print
          print('ROW ${vector.size} ${toHex(sealed.authTag)} $digest');
          return;
        }
        expect(toHex(sealed.authTag), vector.tagHex);
        expect(digest, vector.ciphertextSha256Hex);
      },
      skip: vector.large && !large && !printRows ? 'set AES_GCM_LARGE_VECTORS=1 for the 60 MiB row' : false,
    );
  }
}
