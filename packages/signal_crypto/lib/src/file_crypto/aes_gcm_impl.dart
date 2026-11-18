import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:cryptography/cryptography.dart';
import 'package:pipe_log/pipe_log.dart';

import 'aes_gcm_isolate_payloads.dart';
import 'native_file_cipher.dart';
import 'native_file_cipher_self_check.dart' if (dart.library.js_interop) 'native_file_cipher_self_check_web.dart';
import 'symmetric_encryption_result.dart';
import 'symmetric_encryption_service.dart';

/// Attachment AES-256-GCM, file to file.
///
/// With a [NativeFileCipher] (the app injects one on Android and iOS) files go
/// through the platform's streaming cipher, once it has passed a known-answer
/// self-test ([runNativeFileCipherSelfTest]); otherwise, and whenever the
/// native cipher cannot run, through `AesGcm.with256bits` in an isolate. Both
/// produce the same bytes. A file whose tag does not verify fails with
/// [SecretBoxAuthenticationError] either way and is never retried on the
/// other path.
class AesGcmEncryptionService implements SymmetricEncryptionService {
  static const int _keyLength = 32; // 256 bits
  static const int _ivLength = 12; // 96 bits (standard for GCM)
  static const int _tagLength = 16;

  /// Self-test attempts that could not run (no platform handler yet) before the native cipher is left alone.
  static const int _maxInconclusiveSelfTests = 3;

  final LogFn? _onLog;
  final NativeFileCipher? _native;
  Future<bool>? _nativeReady;
  int _inconclusiveSelfTests = 0;

  AesGcmEncryptionService({LogFn? onLog, NativeFileCipher? nativeCipher}) : _onLog = onLog, _native = nativeCipher;

  @override
  Uint8List generateKey() {
    final SecretKey secretKey = SecretKeyData.random(length: _keyLength);
    return Uint8List.fromList((secretKey as SecretKeyData).bytes);
  }

  @override
  Uint8List generateIV() {
    return Uint8List.fromList(SecretKeyData.random(length: _ivLength).bytes);
  }

  @override
  Future<SymmetricEncryptionResult> encryptFile(File input, String outputPath, Uint8List key, Uint8List iv) async {
    final NativeFileCipher? native = await _usableNative(outputPath, key, iv, null);
    if (native != null) {
      final SymmetricEncryptionResult? result = await _encryptNative(native, input, outputPath, key, iv);
      if (result != null) return result;
    }
    return _encryptDart(input, outputPath, key, iv);
  }

  @override
  Future<File> decryptFile(File input, String outputPath, Uint8List key, Uint8List iv, Uint8List authTag) async {
    final NativeFileCipher? native = await _usableNative(outputPath, key, iv, authTag);
    if (native != null) {
      final File? result = await _decryptNative(native, input, outputPath, key, iv, authTag);
      if (result != null) return result;
    }
    return _decryptDart(input, outputPath, key, iv, authTag);
  }

  Future<SymmetricEncryptionResult?> _encryptNative(
    NativeFileCipher native,
    File input,
    String outputPath,
    Uint8List key,
    Uint8List iv,
  ) async {
    _onLog?.call(LogLevel.debug, 'AES-GCM encryptFile: backend=native:${native.name} in=${input.path} out=$outputPath');
    final Stopwatch sw = Stopwatch()..start();
    try {
      final Uint8List tag = await native.encryptFile(inputPath: input.path, outputPath: outputPath, key: key, iv: iv);
      if (tag.length != _tagLength) throw NativeFileCipherException('tag of ${tag.length} bytes');
      await _expectSameLength(input, outputPath);
      sw.stop();
      _onLog?.call(
        LogLevel.debug,
        'AES-GCM encryptFile: done backend=native:${native.name} out=$outputPath '
        'authTagLen=${tag.length} elapsedMs=${sw.elapsedMilliseconds}',
      );
      return SymmetricEncryptionResult(encryptedFile: File(outputPath), authTag: tag);
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'AES-GCM encryptFile: native backend failed, using Dart in=${input.path} error=$e');
      return null;
    }
  }

  Future<File?> _decryptNative(
    NativeFileCipher native,
    File input,
    String outputPath,
    Uint8List key,
    Uint8List iv,
    Uint8List authTag,
  ) async {
    _onLog?.call(LogLevel.debug, 'AES-GCM decryptFile: backend=native:${native.name} in=${input.path} out=$outputPath');
    final Stopwatch sw = Stopwatch()..start();
    try {
      await native.decryptFile(inputPath: input.path, outputPath: outputPath, key: key, iv: iv, authTag: authTag);
    } on NativeFileCipherAuthenticationException catch (e) {
      // The data failed authentication: the Dart path would say the same, so it is not asked.
      _onLog?.call(LogLevel.warn, 'AES-GCM decryptFile: authentication failed backend=native:${native.name} in=${input.path} error=$e');
      throw SecretBoxAuthenticationError();
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'AES-GCM decryptFile: native backend failed, using Dart in=${input.path} error=$e');
      return null;
    }
    try {
      await _expectSameLength(input, outputPath);
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'AES-GCM decryptFile: native output rejected, using Dart in=${input.path} error=$e');
      await _deleteQuietly(outputPath);
      return null;
    }
    sw.stop();
    _onLog?.call(
      LogLevel.debug,
      'AES-GCM decryptFile: done backend=native:${native.name} out=$outputPath elapsedMs=${sw.elapsedMilliseconds}',
    );
    return File(outputPath);
  }

  Future<SymmetricEncryptionResult> _encryptDart(File input, String outputPath, Uint8List key, Uint8List iv) async {
    _onLog?.call(LogLevel.debug, 'AES-GCM encryptFile: dispatching to isolate backend=dart in=${input.path} out=$outputPath');
    final EncryptionPayload payload = EncryptionPayload(inputPath: input.path, outputPath: outputPath, key: key, iv: iv);
    final Stopwatch sw = Stopwatch()..start();

    try {
      final EncryptionResultPayload result = await Isolate.run(() => encryptFileIsolate(payload));
      sw.stop();
      _onLog?.call(
        LogLevel.debug,
        'AES-GCM encryptFile: isolate done backend=dart out=${result.outputPath} '
        'authTagLen=${result.authTag.length} elapsedMs=${sw.elapsedMilliseconds}',
      );
      return SymmetricEncryptionResult(encryptedFile: File(result.outputPath), authTag: result.authTag);
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'AES-GCM encryptFile: isolate failed backend=dart in=${input.path} error=$e');
      rethrow;
    }
  }

  Future<File> _decryptDart(File input, String outputPath, Uint8List key, Uint8List iv, Uint8List authTag) async {
    _onLog?.call(LogLevel.debug, 'AES-GCM decryptFile: dispatching to isolate backend=dart in=${input.path} out=$outputPath');
    final DecryptionPayload payload = DecryptionPayload(inputPath: input.path, outputPath: outputPath, key: key, iv: iv, authTag: authTag);
    final Stopwatch sw = Stopwatch()..start();

    try {
      final String resultPath = await Isolate.run(() => decryptFileIsolate(payload));
      sw.stop();
      _onLog?.call(LogLevel.debug, 'AES-GCM decryptFile: isolate done backend=dart out=$resultPath elapsedMs=${sw.elapsedMilliseconds}');
      return File(resultPath);
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'AES-GCM decryptFile: isolate failed backend=dart in=${input.path} error=$e');
      rethrow;
    }
  }

  /// The native cipher when there is one, the inputs have the sizes it takes,
  /// and it has passed its self-test (run once, beside [outputPath]).
  Future<NativeFileCipher?> _usableNative(String outputPath, Uint8List key, Uint8List iv, Uint8List? authTag) async {
    final NativeFileCipher? native = _native;
    if (native == null || key.length != _keyLength || iv.length != _ivLength || (authTag != null && authTag.length != _tagLength)) {
      return null;
    }
    final bool ready = await (_nativeReady ??= _selfTest(native, File(outputPath).parent.path));
    return ready ? native : null;
  }

  Future<bool> _selfTest(NativeFileCipher native, String scratchParent) async {
    final Stopwatch sw = Stopwatch()..start();
    String detail = '';
    final NativeSelfTestOutcome outcome = await runNativeFileCipherSelfTest(native, scratchParent, onDetail: (String d) => detail = d);
    final String line =
        'AES-GCM native self-test backend=native:${native.name} outcome=${outcome.name} elapsedMs=${sw.elapsedMilliseconds}';
    switch (outcome) {
      case NativeSelfTestOutcome.passed:
        _onLog?.call(LogLevel.info, line);
        return true;
      case NativeSelfTestOutcome.failed:
        _onLog?.call(LogLevel.error, '$line — the Dart path handles every file from now on: $detail');
        return false;
      case NativeSelfTestOutcome.inconclusive:
        _inconclusiveSelfTests++;
        if (_inconclusiveSelfTests < _maxInconclusiveSelfTests) {
          _nativeReady = null; // Try again on a later file.
        }
        _onLog?.call(LogLevel.warn, '$line attempt=$_inconclusiveSelfTests: $detail');
        return false;
    }
  }

  static Future<void> _expectSameLength(File input, String outputPath) async {
    final int inputLength = await input.length();
    final int outputLength = await File(outputPath).length();
    if (inputLength != outputLength) {
      throw NativeFileCipherException('output is $outputLength bytes for $inputLength');
    }
  }

  static Future<void> _deleteQuietly(String path) async {
    try {
      await File(path).delete();
    } on FileSystemException {
      // Already gone.
    }
  }
}
