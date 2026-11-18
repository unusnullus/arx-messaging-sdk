import 'dart:io';
import 'dart:typed_data';

import 'native_file_cipher.dart';
import 'native_file_cipher_self_check_outcome.dart';

export 'native_file_cipher_self_check_outcome.dart';

/// One AES-256-GCM known answer (NIST CAVP `gcmEncryptExtIV256.rsp`, 96-bit IV, no AAD).
class _Vector {
  const _Vector(this.key, this.iv, this.plaintext, this.ciphertext, this.tag);

  final String key;
  final String iv;
  final String plaintext;
  final String ciphertext;
  final String tag;
}

const List<_Vector> _vectors = <_Vector>[
  // 51 bytes: three full blocks and a partial one.
  _Vector(
    '1fded32d5999de4a76e0f8082108823aef60417e1896cf4218a2fa90f632ec8a',
    '1f3afa4711e9474f32e70462',
    '06b2c75853df9aeb17befd33cea81c630b0fc53667ff45199c629c8e15dce41e530aa792f796b8138eeab2e86c7b7bee1d40b0',
    '91fbd061ddc5a7fcc9513fcdfdc9c3a7c5d4d64cedf6a9c24ab8a77c36eefbf1c5dc00bc50121b96456c8cd8b6ff1f8b3e480f',
    '30096d340f3d5c42d82a6f475def23eb',
  ),
  // Empty file.
  _Vector(
    'b52c505a37d78eda5dd34f20c22540ea1b58963cf8e5bf8ffa85f9f2492505b4',
    '516c33929df5a3284ff463d7',
    '',
    '',
    'bdc1ac884d332457a1d2664f168c76f0',
  ),
];

class _WrongAnswer implements Exception {
  const _WrongAnswer(this.what);

  final String what;

  @override
  String toString() => what;
}

/// Runs [cipher] end to end — platform call, file I/O, the `.part` rename and
/// the tag check — on public NIST answers, in a scratch directory made under
/// [scratchParent] and removed after. Each vector must encrypt to the known
/// ciphertext and tag, decrypt back, and refuse a flipped tag and a flipped
/// ciphertext byte with [NativeFileCipherAuthenticationException], leaving no
/// output and no `.part`. Only public test data is written.
///
/// [onDetail] receives the reason when the outcome is not [NativeSelfTestOutcome.passed].
Future<NativeSelfTestOutcome> runNativeFileCipherSelfTest(
  NativeFileCipher cipher,
  String scratchParent, {
  void Function(String detail)? onDetail,
}) async {
  final Directory scratch;
  try {
    scratch = await Directory(scratchParent).createTemp('.aes-gcm-self-test-');
  } on FileSystemException catch (e) {
    onDetail?.call('no scratch directory: $e');
    return NativeSelfTestOutcome.inconclusive;
  }
  try {
    for (int i = 0; i < _vectors.length; i++) {
      await _check(cipher, _vectors[i], '${scratch.path}/v$i');
    }
    return NativeSelfTestOutcome.passed;
  } on NativeFileCipherAuthenticationException catch (e) {
    onDetail?.call('refused a valid file: $e');
    return NativeSelfTestOutcome.failed;
  } on NativeFileCipherException catch (e) {
    onDetail?.call('could not run: $e');
    return NativeSelfTestOutcome.inconclusive;
  } on FileSystemException catch (e) {
    onDetail?.call('scratch I/O: $e');
    return NativeSelfTestOutcome.inconclusive;
  } catch (e) {
    onDetail?.call('wrong answer: $e');
    return NativeSelfTestOutcome.failed;
  } finally {
    try {
      await scratch.delete(recursive: true);
    } on FileSystemException {
      // Public test data only; nothing to protect.
    }
  }
}

Future<void> _check(NativeFileCipher cipher, _Vector vector, String base) async {
  final Uint8List key = _hex(vector.key);
  final Uint8List iv = _hex(vector.iv);
  final String plainPath = '$base.plain';
  final String sealedPath = '$base.sealed';
  final String openedPath = '$base.opened';
  await File(plainPath).writeAsBytes(_hex(vector.plaintext), flush: true);

  final Uint8List tag = await cipher.encryptFile(inputPath: plainPath, outputPath: sealedPath, key: key, iv: iv);
  if (_toHex(tag) != vector.tag) throw const _WrongAnswer('tag');
  final Uint8List sealed = await File(sealedPath).readAsBytes();
  if (_toHex(sealed) != vector.ciphertext) throw const _WrongAnswer('ciphertext');
  if (await File('$sealedPath.part').exists()) throw const _WrongAnswer('.part left after encrypt');

  await cipher.decryptFile(inputPath: sealedPath, outputPath: openedPath, key: key, iv: iv, authTag: tag);
  if (_toHex(await File(openedPath).readAsBytes()) != vector.plaintext) throw const _WrongAnswer('plaintext');

  await _expectRefused(cipher, sealedPath, '$base.bad-tag', key, iv, _flip(tag, tag.length - 1));
  if (sealed.isNotEmpty) {
    final String tamperedPath = '$base.tampered';
    await File(tamperedPath).writeAsBytes(_flip(sealed, sealed.length ~/ 2), flush: true);
    await _expectRefused(cipher, tamperedPath, '$base.bad-ciphertext', key, iv, tag);
  }
}

Future<void> _expectRefused(
  NativeFileCipher cipher,
  String sealedPath,
  String outputPath,
  Uint8List key,
  Uint8List iv,
  Uint8List tag,
) async {
  bool refused = false;
  try {
    await cipher.decryptFile(inputPath: sealedPath, outputPath: outputPath, key: key, iv: iv, authTag: tag);
  } on NativeFileCipherAuthenticationException {
    refused = true;
  } on NativeFileCipherException catch (e) {
    throw _WrongAnswer('tampered input failed as $e, not as an authentication failure');
  }
  if (!refused) throw const _WrongAnswer('tampered input accepted');
  if (await File(outputPath).exists() || await File('$outputPath.part').exists()) {
    throw const _WrongAnswer('output left after a refused decrypt');
  }
}

Uint8List _flip(Uint8List bytes, int index) => Uint8List.fromList(bytes)..[index] ^= 0x01;

Uint8List _hex(String text) =>
    Uint8List.fromList(List<int>.generate(text.length ~/ 2, (int i) => int.parse(text.substring(2 * i, 2 * i + 2), radix: 16)));

String _toHex(List<int> bytes) => bytes.map((int b) => b.toRadixString(16).padLeft(2, '0')).join();
