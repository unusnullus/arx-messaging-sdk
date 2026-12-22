import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/adapters/file_encryption_service_impl.dart';
import 'package:signal_secure_messenger/src/types/file_encryption_result.dart';

class _FakeFileCryptoService implements FileCryptoService {
  @override
  Future<EncryptedFileResult> encryptFile(String inputPath, String outputPath) async {
    return EncryptedFileResult(
      outputPath: outputPath,
      key: Uint8List.fromList(List<int>.generate(32, (int i) => i)),
      iv: Uint8List.fromList(List<int>.generate(12, (int i) => i + 100)),
      authTag: Uint8List.fromList(List<int>.generate(16, (int i) => i + 200)),
    );
  }

  @override
  Future<String> decryptFile(String inputPath, String outputPath, EncryptedFileResult keyMaterial) async {
    return outputPath;
  }
}

void main() {
  late _FakeFileCryptoService fakeCrypto;
  late FileEncryptionServiceImpl service;

  setUp(() {
    fakeCrypto = _FakeFileCryptoService();
    service = FileEncryptionServiceImpl(fileCrypto: fakeCrypto);
  });

  group('FileEncryptionServiceImpl', () {
    test('key material serialization round-trips correctly', () {
      final Uint8List key = Uint8List.fromList(List<int>.generate(32, (int i) => i));
      final Uint8List iv = Uint8List.fromList(List<int>.generate(12, (int i) => i + 100));
      final Uint8List authTag = Uint8List.fromList(List<int>.generate(16, (int i) => i + 200));

      // Serialize (same logic as adapter)
      final Map<String, String> map = <String, String>{'k': base64Encode(key), 'i': base64Encode(iv), 'a': base64Encode(authTag)};
      final String opaque = base64Encode(utf8.encode(jsonEncode(map)));

      // Deserialize
      final Map<String, dynamic> parsed = jsonDecode(utf8.decode(base64Decode(opaque))) as Map<String, dynamic>;

      expect(base64Decode(parsed['k'] as String), equals(key));
      expect(base64Decode(parsed['i'] as String), equals(iv));
      expect(base64Decode(parsed['a'] as String), equals(authTag));
    });

    test('encryptFile returns result with opaque key', () async {
      final FileEncryptionResult result = await service.encryptFile(file: File('/tmp/test.dat'), messageId: 'msg-1');

      expect(result.fileEncryptionKey, isNotEmpty);
      expect(() => base64Decode(result.fileEncryptionKey), returnsNormally);
    });

    test('opaque key contains key, iv, and authTag with correct sizes', () async {
      final FileEncryptionResult result = await service.encryptFile(file: File('/tmp/input.bin'), messageId: 'msg-2');

      final Map<String, dynamic> parsed = jsonDecode(utf8.decode(base64Decode(result.fileEncryptionKey))) as Map<String, dynamic>;

      expect(parsed.containsKey('k'), isTrue);
      expect(parsed.containsKey('i'), isTrue);
      expect(parsed.containsKey('a'), isTrue);
      expect(base64Decode(parsed['k'] as String), hasLength(32));
      expect(base64Decode(parsed['i'] as String), hasLength(12));
      expect(base64Decode(parsed['a'] as String), hasLength(16));
    });

    test('decryptFile delegates to FileCryptoService', () async {
      final FileEncryptionResult encResult = await service.encryptFile(file: File('/tmp/original.bin'), messageId: 'msg-3');

      final File decrypted = await service.decryptFile(
        encryptedFile: File('/tmp/encrypted.bin'),
        outputPath: '/tmp/decrypted.bin',
        fileEncryptionKey: encResult.fileEncryptionKey,
      );

      expect(decrypted.path, equals('/tmp/decrypted.bin'));
    });

    // B7 (PRD-SSM-01) — additional coverage for paths the original
    // _FakeFileCryptoService cannot exercise.

    test('encryptFile uses outputPath relative to the input file directory', () async {
      // Pin: silently changing the output-path scheme would orphan
      // every encrypted file (the receiver expects them under the
      // documented directory).
      final _PathRecordingFileCryptoService recorder = _PathRecordingFileCryptoService();
      final FileEncryptionServiceImpl recordingService = FileEncryptionServiceImpl(fileCrypto: recorder);

      await recordingService.encryptFile(file: File('/some/path/foo.bin'), messageId: 'msg-out-1');

      expect(recorder.lastInputPath, equals('/some/path/foo.bin'));
      expect(recorder.lastOutputPath, equals('/some/path/encrypted_msg-out-1'));
    });

    test("decryptFile hands the crypto service a JSON blob's key, IV and tag, each from its own key (PRD-279K X3.1a)", () async {
      final Uint8List key = Uint8List.fromList(List<int>.generate(32, (int i) => i));
      final Uint8List iv = Uint8List.fromList(List<int>.generate(12, (int i) => i + 100));
      final Uint8List authTag = Uint8List.fromList(List<int>.generate(16, (int i) => i + 200));
      final String opaque = base64Encode(
        utf8.encode(jsonEncode(<String, String>{'k': base64Encode(key), 'i': base64Encode(iv), 'a': base64Encode(authTag)})),
      );

      final _CapturingFileCryptoService capturing = _CapturingFileCryptoService();
      final Object? failure = await FileEncryptionServiceImpl(fileCrypto: capturing)
          .decryptFile(encryptedFile: File('/tmp/json.enc'), outputPath: '/tmp/json.out', fileEncryptionKey: opaque)
          .then<Object?>((File _) => null, onError: (Object error) => error);
      expect(failure, isNull, reason: 'a JSON blob is read, not refused');

      expect(capturing.lastKeyMaterial!.key, equals(key));
      expect(capturing.lastKeyMaterial!.iv, equals(iv));
      expect(capturing.lastKeyMaterial!.authTag, equals(authTag));
    });

    group('legacy raw-concat key material', () {
      test('decodes a 32+12+16 byte legacy blob via the raw-concat fallback', () async {
        // Pin: messages encrypted by the pre-PRD-50G client must remain
        // decryptable. The legacy format is `key || iv || authTag`
        // base64-encoded; the deserializer falls back to it whenever
        // the JSON parse fails.
        final Uint8List key = Uint8List.fromList(List<int>.generate(32, (int i) => i));
        final Uint8List iv = Uint8List.fromList(List<int>.generate(12, (int i) => i + 100));
        final Uint8List authTag = Uint8List.fromList(List<int>.generate(16, (int i) => i + 200));
        final Uint8List concat = Uint8List.fromList(<int>[...key, ...iv, ...authTag]);
        final String legacyOpaque = base64Encode(concat);

        final _CapturingFileCryptoService capturing = _CapturingFileCryptoService();
        final FileEncryptionServiceImpl legacyService = FileEncryptionServiceImpl(fileCrypto: capturing);

        final Object? failure = await legacyService
            .decryptFile(encryptedFile: File('/tmp/legacy.enc'), outputPath: '/tmp/legacy.out', fileEncryptionKey: legacyOpaque)
            .then<Object?>((File _) => null, onError: (Object error) => error);
        expect(failure, isNull, reason: 'a legacy blob is read, not refused');

        expect(capturing.lastKeyMaterial, isNotNull);
        expect(capturing.lastKeyMaterial!.key, equals(key));
        expect(capturing.lastKeyMaterial!.iv, equals(iv));
        expect(capturing.lastKeyMaterial!.authTag, equals(authTag));
      });

      test('a too-short opaque blob (<44 bytes) rethrows the JSON parse error', () async {
        final _CapturingFileCryptoService capturing = _CapturingFileCryptoService();
        final FileEncryptionServiceImpl legacyService = FileEncryptionServiceImpl(fileCrypto: capturing);

        // 30 bytes — under the 44-byte legacy minimum — and not valid
        // JSON either. Must rethrow.
        final String shortOpaque = base64Encode(Uint8List.fromList(List<int>.generate(30, (int i) => i)));

        await expectLater(
          legacyService.decryptFile(encryptedFile: File('/tmp/x.enc'), outputPath: '/tmp/x.out', fileEncryptionKey: shortOpaque),
          throwsA(anything),
        );
      });
    });

    group('real Signal file crypto round-trip', () {
      test('encrypt → decrypt yields the original bytes', () async {
        final Directory tmp = await Directory.systemTemp.createTemp('ssm_b7_');
        addTearDown(() async {
          await tmp.delete(recursive: true);
        });

        final File source = File('${tmp.path}/in.bin');
        final List<int> original = List<int>.generate(4096, (int i) => i % 256);
        await source.writeAsBytes(original);

        final FileEncryptionServiceImpl realService = FileEncryptionServiceImpl(
          fileCrypto: SignalFileCryptoService(symmetric: AesGcmEncryptionService()),
        );

        final FileEncryptionResult enc = await realService.encryptFile(file: source, messageId: 'rt-1');
        expect(enc.encryptedFile.existsSync(), isTrue);
        // Encrypted bytes must differ from the source.
        expect(await enc.encryptedFile.readAsBytes(), isNot(equals(original)));

        final File decrypted = await realService.decryptFile(
          encryptedFile: enc.encryptedFile,
          outputPath: '${tmp.path}/out.bin',
          fileEncryptionKey: enc.fileEncryptionKey,
        );
        expect(await decrypted.readAsBytes(), equals(original));
      });

      test('opaque key shape after a real encryption is still {k, i, a} JSON', () async {
        final Directory tmp = await Directory.systemTemp.createTemp('ssm_b7_shape_');
        addTearDown(() async {
          await tmp.delete(recursive: true);
        });

        final File source = File('${tmp.path}/in.bin');
        await source.writeAsBytes(List<int>.generate(64, (int i) => i));

        final FileEncryptionServiceImpl realService = FileEncryptionServiceImpl(
          fileCrypto: SignalFileCryptoService(symmetric: AesGcmEncryptionService()),
        );
        final FileEncryptionResult enc = await realService.encryptFile(file: source, messageId: 'rt-shape');

        final Map<String, dynamic> parsed = jsonDecode(utf8.decode(base64Decode(enc.fileEncryptionKey))) as Map<String, dynamic>;
        expect(parsed.keys.toSet(), equals(<String>{'k', 'i', 'a'}));
        expect(base64Decode(parsed['k'] as String), hasLength(32));
        expect(base64Decode(parsed['i'] as String), hasLength(12));
      });
    });

    group('logging', () {
      test('encryptFile and decryptFile emit info log lines when wired', () async {
        final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];
        final FileEncryptionServiceImpl loggingService = FileEncryptionServiceImpl(
          fileCrypto: _PathRecordingFileCryptoService(),
          onLog: (LogLevel l, String m) => captured.add((level: l, message: m)),
        );

        final FileEncryptionResult encrypted = await loggingService.encryptFile(file: File('/tmp/private.bin'), messageId: 'private-id');
        final File restored = await loggingService.decryptFile(
          encryptedFile: encrypted.encryptedFile,
          outputPath: '/tmp/private-output.bin',
          fileEncryptionKey: encrypted.fileEncryptionKey,
        );
        expect(encrypted.encryptedFile.path, '/tmp/encrypted_private-id');
        expect(restored.path, '/tmp/private-output.bin');
        expect(captured, <({LogLevel level, String message})>[
          (level: LogLevel.info, message: 'FileEncryptionServiceImpl.encryptFile'),
          (level: LogLevel.info, message: 'FileEncryptionServiceImpl.decryptFile'),
        ]);
      });
    });
  });
}

class _PathRecordingFileCryptoService implements FileCryptoService {
  String? lastInputPath;
  String? lastOutputPath;

  @override
  Future<EncryptedFileResult> encryptFile(String inputPath, String outputPath) async {
    lastInputPath = inputPath;
    lastOutputPath = outputPath;
    return EncryptedFileResult(outputPath: outputPath, key: Uint8List(32), iv: Uint8List(12), authTag: Uint8List(16));
  }

  @override
  Future<String> decryptFile(String inputPath, String outputPath, EncryptedFileResult keyMaterial) async {
    return outputPath;
  }
}

class _CapturingFileCryptoService implements FileCryptoService {
  EncryptedFileResult? lastKeyMaterial;

  @override
  Future<EncryptedFileResult> encryptFile(String inputPath, String outputPath) async {
    return EncryptedFileResult(outputPath: outputPath, key: Uint8List(32), iv: Uint8List(12), authTag: Uint8List(16));
  }

  @override
  Future<String> decryptFile(String inputPath, String outputPath, EncryptedFileResult keyMaterial) async {
    lastKeyMaterial = keyMaterial;
    return outputPath;
  }
}
