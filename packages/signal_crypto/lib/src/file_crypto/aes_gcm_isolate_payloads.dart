import 'dart:io';
import 'dart:typed_data';

import 'package:cryptography/cryptography.dart';

class EncryptionPayload {
  final String inputPath;
  final String outputPath;
  final Uint8List key;
  final Uint8List iv;

  const EncryptionPayload({required this.inputPath, required this.outputPath, required this.key, required this.iv});
}

class DecryptionPayload {
  final String inputPath;
  final String outputPath;
  final Uint8List key;
  final Uint8List iv;
  final Uint8List authTag;

  const DecryptionPayload({required this.inputPath, required this.outputPath, required this.key, required this.iv, required this.authTag});
}

class EncryptionResultPayload {
  final String outputPath;
  final Uint8List authTag;

  const EncryptionResultPayload({required this.outputPath, required this.authTag});
}

Future<EncryptionResultPayload> encryptFileIsolate(EncryptionPayload payload) async {
  final AesGcm algorithm = AesGcm.with256bits(nonceLength: payload.iv.length);

  final Uint8List plainBytes = await File(payload.inputPath).readAsBytes();

  final SecretBox secretBox = await algorithm.encrypt(plainBytes, secretKey: SecretKeyData(payload.key), nonce: payload.iv);

  final File outputFile = File(payload.outputPath);
  await outputFile.writeAsBytes(secretBox.cipherText);

  return EncryptionResultPayload(outputPath: payload.outputPath, authTag: Uint8List.fromList(secretBox.mac.bytes));
}

Future<String> decryptFileIsolate(DecryptionPayload payload) async {
  final AesGcm algorithm = AesGcm.with256bits(nonceLength: payload.iv.length);

  final Uint8List cipherBytes = await File(payload.inputPath).readAsBytes();

  final SecretBox secretBox = SecretBox(cipherBytes, nonce: payload.iv, mac: Mac(payload.authTag));

  final List<int> decryptedBytes = await algorithm.decrypt(secretBox, secretKey: SecretKeyData(payload.key));

  final File outputFile = File(payload.outputPath);
  await outputFile.writeAsBytes(decryptedBytes);

  return payload.outputPath;
}
