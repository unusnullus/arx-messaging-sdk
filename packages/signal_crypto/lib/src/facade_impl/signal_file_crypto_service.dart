import 'dart:io';
import 'dart:typed_data';

import '../facade/file_crypto_service.dart';
import '../facade/models/encrypted_file_result.dart';
import '../file_crypto/symmetric_encryption_result.dart';
import '../file_crypto/symmetric_encryption_service.dart';
import 'package:pipe_log/pipe_log.dart';

/// Wraps [SymmetricEncryptionService] behind the opaque
/// [FileCryptoService] interface.
class SignalFileCryptoService implements FileCryptoService {
  final SymmetricEncryptionService _symmetric;
  final LogFn? _onLog;

  SignalFileCryptoService({required SymmetricEncryptionService symmetric, LogFn? onLog}) : _symmetric = symmetric, _onLog = onLog;

  @override
  Future<EncryptedFileResult> encryptFile(String inputPath, String outputPath) async {
    final File input = File(inputPath);
    final int? inputSize = await _safeLength(input);
    _onLog?.call(LogLevel.info, 'encryptFile: start in=$inputPath out=$outputPath inputBytes=${inputSize ?? 'unknown'}');
    final Stopwatch sw = Stopwatch()..start();

    try {
      final Uint8List key = _symmetric.generateKey();
      final Uint8List iv = _symmetric.generateIV();
      _onLog?.call(LogLevel.debug, 'encryptFile: generated key/iv keyLen=${key.length} ivLen=${iv.length}');

      final SymmetricEncryptionResult result = await _symmetric.encryptFile(input, outputPath, key, iv);
      final int? outSize = await _safeLength(result.encryptedFile);
      sw.stop();

      _onLog?.call(
        LogLevel.info,
        'encryptFile: done out=${result.encryptedFile.path} '
        'outputBytes=${outSize ?? 'unknown'} authTagLen=${result.authTag.length} elapsedMs=${sw.elapsedMilliseconds}',
      );
      return EncryptedFileResult(outputPath: result.encryptedFile.path, key: key, iv: iv, authTag: result.authTag);
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'encryptFile: failed in=$inputPath out=$outputPath error=$e');
      rethrow;
    }
  }

  @override
  Future<String> decryptFile(String inputPath, String outputPath, EncryptedFileResult keyMaterial) async {
    final File input = File(inputPath);
    final int? inputSize = await _safeLength(input);
    _onLog?.call(
      LogLevel.info,
      'decryptFile: start in=$inputPath out=$outputPath inputBytes=${inputSize ?? 'unknown'} '
      'keyLen=${keyMaterial.key.length} ivLen=${keyMaterial.iv.length} authTagLen=${keyMaterial.authTag.length}',
    );
    final Stopwatch sw = Stopwatch()..start();

    try {
      final File file = await _symmetric.decryptFile(input, outputPath, keyMaterial.key, keyMaterial.iv, keyMaterial.authTag);
      final int? outSize = await _safeLength(file);
      sw.stop();
      _onLog?.call(
        LogLevel.info,
        'decryptFile: done out=$outputPath outputBytes=${outSize ?? 'unknown'} elapsedMs=${sw.elapsedMilliseconds}',
      );
      return file.path;
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'decryptFile: failed in=$inputPath out=$outputPath error=$e');
      rethrow;
    }
  }

  Future<int?> _safeLength(File file) async {
    try {
      return await file.length();
    } catch (_) {
      return null;
    }
  }
}
