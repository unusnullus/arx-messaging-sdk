import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:cryptography/cryptography.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

/// A stand-in for the platform cipher: right answers through the Dart
/// AES-GCM, with the `.part` contract, plus switches to misbehave.
class _FakeNative implements NativeFileCipher {
  _FakeNative({this.corruptCiphertext = false, this.acceptAnyTag = false, this.unavailable = false});

  final bool corruptCiphertext;
  final bool acceptAnyTag;
  bool unavailable;

  /// Thrown by the next user-file call (after the self-test), once.
  NativeFileCipherException? failNextUserCall;
  bool selfTestDone = false;
  int encryptCalls = 0;
  int decryptCalls = 0;
  final List<String> userOutputs = <String>[];

  @override
  String get name => 'fake';

  @override
  Future<Uint8List> encryptFile({
    required String inputPath,
    required String outputPath,
    required Uint8List key,
    required Uint8List iv,
  }) async {
    encryptCalls++;
    _maybeFail(outputPath);
    final SecretBox box = await AesGcm.with256bits().encrypt(await File(inputPath).readAsBytes(), secretKey: SecretKeyData(key), nonce: iv);
    final Uint8List sealed = Uint8List.fromList(box.cipherText);
    if (corruptCiphertext && sealed.isNotEmpty) sealed[0] ^= 1;
    await File('$outputPath.part').writeAsBytes(sealed);
    await File('$outputPath.part').rename(outputPath);
    return Uint8List.fromList(box.mac.bytes);
  }

  @override
  Future<void> decryptFile({
    required String inputPath,
    required String outputPath,
    required Uint8List key,
    required Uint8List iv,
    required Uint8List authTag,
  }) async {
    decryptCalls++;
    _maybeFail(outputPath);
    final Uint8List sealed = await File(inputPath).readAsBytes();
    List<int> plain;
    try {
      plain = await AesGcm.with256bits().decrypt(
        SecretBox(sealed, nonce: iv, mac: Mac(authTag)),
        secretKey: SecretKeyData(key),
      );
    } on SecretBoxAuthenticationError {
      if (!acceptAnyTag) throw const NativeFileCipherAuthenticationException();
      plain = sealed;
    }
    await File('$outputPath.part').writeAsBytes(plain);
    await File('$outputPath.part').rename(outputPath);
  }

  void _maybeFail(String outputPath) {
    if (unavailable) throw const NativeFileCipherException('no host handler');
    final bool selfTest = outputPath.contains('.aes-gcm-self-test-');
    if (!selfTest) {
      selfTestDone = true;
      userOutputs.add(outputPath);
      final NativeFileCipherException? failure = failNextUserCall;
      failNextUserCall = null;
      if (failure != null) throw failure;
    }
  }
}

void main() {
  late Directory dir;
  late List<String> logs;
  final Random random = Random(42);

  setUp(() {
    dir = Directory.systemTemp.createTempSync('aes_gcm_native_');
    logs = <String>[];
  });
  tearDown(() => dir.deleteSync(recursive: true));

  void log(LogLevel level, String message) => logs.add('${level.name} $message');

  Uint8List bytes(int n) => Uint8List.fromList(List<int>.generate(n, (_) => random.nextInt(256)));

  File plainFile(int size) => File('${dir.path}/plain')..writeAsBytesSync(bytes(size));

  Future<SymmetricEncryptionResult> dartSeal(File plain, Uint8List key, Uint8List iv) =>
      AesGcmEncryptionService().encryptFile(plain, '${dir.path}/dart-sealed', key, iv);

  List<String> leftovers() => dir
      .listSync()
      .map((FileSystemEntity e) => e.path.split('/').last)
      .where((String n) => n.contains('self-test') || n.endsWith('.part'))
      .toList();

  test('a native cipher that passes the self-test handles files, byte-identical to Dart', () async {
    final _FakeNative native = _FakeNative();
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native, onLog: log);
    final File plain = plainFile(5000);
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult sealed = await service.encryptFile(plain, '${dir.path}/sealed', key, iv);
    final SymmetricEncryptionResult reference = await dartSeal(plain, key, iv);
    expect(sealed.authTag, reference.authTag);
    expect(File('${dir.path}/sealed').readAsBytesSync(), File('${dir.path}/dart-sealed').readAsBytesSync());

    final File opened = await service.decryptFile(sealed.encryptedFile, '${dir.path}/opened', key, iv, sealed.authTag);
    expect(opened.readAsBytesSync(), plain.readAsBytesSync());
    expect(native.userOutputs, <String>['${dir.path}/sealed', '${dir.path}/opened']);
    expect(logs.where((String l) => l.contains('outcome=passed')), hasLength(1));
    expect(logs.where((String l) => l.contains('done backend=native:fake') && l.contains('elapsedMs=')), hasLength(2));
    expect(leftovers(), isEmpty);
  });

  test('the self-test runs once for concurrent first calls', () async {
    final _FakeNative native = _FakeNative();
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native, onLog: log);
    final File plain = plainFile(100);
    await Future.wait(<Future<SymmetricEncryptionResult>>[
      for (int i = 0; i < 4; i++) service.encryptFile(plain, '${dir.path}/sealed-$i', service.generateKey(), service.generateIV()),
    ]);
    expect(logs.where((String l) => l.contains('native self-test')), hasLength(1));
    expect(native.userOutputs, hasLength(4));
  });

  test('a native cipher that gives a wrong answer is never used for user files', () async {
    final _FakeNative native = _FakeNative(corruptCiphertext: true);
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native, onLog: log);
    final File plain = plainFile(3000);
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    final SymmetricEncryptionResult sealed = await service.encryptFile(plain, '${dir.path}/sealed', key, iv);
    expect(sealed.authTag, (await dartSeal(plain, key, iv)).authTag);
    expect(File('${dir.path}/sealed').readAsBytesSync(), File('${dir.path}/dart-sealed').readAsBytesSync());
    await service.decryptFile(sealed.encryptedFile, '${dir.path}/opened', key, iv, sealed.authTag);
    await service.encryptFile(plain, '${dir.path}/sealed-2', key, iv);

    expect(native.userOutputs, isEmpty);
    expect(logs.where((String l) => l.startsWith('error') && l.contains('outcome=failed')), hasLength(1));
    expect(logs.where((String l) => l.contains('isolate done backend=dart')), hasLength(3));
    expect(leftovers(), isEmpty);
  });

  test('a native cipher that accepts a tampered tag fails the self-test', () async {
    final _FakeNative native = _FakeNative(acceptAnyTag: true);
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native, onLog: log);
    await service.encryptFile(plainFile(10), '${dir.path}/sealed', service.generateKey(), service.generateIV());
    expect(native.userOutputs, isEmpty);
    expect(logs.where((String l) => l.contains('outcome=failed')), hasLength(1));
  });

  test('an unavailable native cipher is asked again a few times, then left alone', () async {
    final _FakeNative native = _FakeNative(unavailable: true);
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native, onLog: log);
    final File plain = plainFile(10);
    for (int i = 0; i < 5; i++) {
      await service.encryptFile(plain, '${dir.path}/sealed-$i', service.generateKey(), service.generateIV());
    }
    expect(native.encryptCalls, 3);
    expect(logs.where((String l) => l.contains('outcome=inconclusive')), hasLength(3));
    expect(logs.where((String l) => l.contains('isolate done backend=dart')), hasLength(5));
    expect(leftovers(), isEmpty);
  });

  test('a native cipher that becomes available is used after an inconclusive self-test', () async {
    final _FakeNative native = _FakeNative(unavailable: true);
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native, onLog: log);
    final File plain = plainFile(10);
    await service.encryptFile(plain, '${dir.path}/sealed-0', service.generateKey(), service.generateIV());
    native.unavailable = false;
    await service.encryptFile(plain, '${dir.path}/sealed-1', service.generateKey(), service.generateIV());
    expect(native.userOutputs, <String>['${dir.path}/sealed-1']);
  });

  test('a native error on a user file falls back to Dart with the same result', () async {
    final _FakeNative native = _FakeNative();
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native, onLog: log);
    final File plain = plainFile(2000);
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();

    native.failNextUserCall = const NativeFileCipherException('io_error: disk');
    final SymmetricEncryptionResult sealed = await service.encryptFile(plain, '${dir.path}/sealed', key, iv);
    expect(sealed.authTag, (await dartSeal(plain, key, iv)).authTag);

    native.failNextUserCall = const NativeFileCipherException('io_error: disk');
    final File opened = await service.decryptFile(sealed.encryptedFile, '${dir.path}/opened', key, iv, sealed.authTag);
    expect(opened.readAsBytesSync(), plain.readAsBytesSync());
    expect(logs.where((String l) => l.contains('native backend failed, using Dart')), hasLength(2));
  });

  test('an authentication failure from the native cipher is final: no Dart retry, no output', () async {
    final _FakeNative native = _FakeNative();
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native, onLog: log);
    final File plain = plainFile(2000);
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();
    final SymmetricEncryptionResult sealed = await dartSeal(plain, key, iv);
    await service.encryptFile(plain, '${dir.path}/warm-up', key, iv); // Self-test passes here.

    // The tag is valid, so the Dart path WOULD succeed: refusing proves it was not asked.
    native.failNextUserCall = const NativeFileCipherAuthenticationException();
    await expectLater(
      service.decryptFile(sealed.encryptedFile, '${dir.path}/opened', key, iv, sealed.authTag),
      throwsA(isA<SecretBoxAuthenticationError>()),
    );
    expect(File('${dir.path}/opened').existsSync(), isFalse);
    expect(logs.where((String l) => l.contains('using Dart') || l.contains('backend=dart in=')), isEmpty);
  });

  test('a tampered file fails on the native path as it does on the Dart path', () async {
    final _FakeNative native = _FakeNative();
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native);
    final File plain = plainFile(500);
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();
    final SymmetricEncryptionResult sealed = await service.encryptFile(plain, '${dir.path}/sealed', key, iv);
    final Uint8List badTag = Uint8List.fromList(sealed.authTag)..[0] ^= 1;

    await expectLater(
      service.decryptFile(sealed.encryptedFile, '${dir.path}/a', key, iv, badTag),
      throwsA(isA<SecretBoxAuthenticationError>()),
    );
    await expectLater(
      AesGcmEncryptionService().decryptFile(sealed.encryptedFile, '${dir.path}/b', key, iv, badTag),
      throwsA(isA<SecretBoxAuthenticationError>()),
    );
    expect(File('${dir.path}/a').existsSync(), isFalse);
    expect(native.decryptCalls, greaterThan(0));
  });

  test('inputs the native cipher does not take go to Dart without a self-test', () async {
    final _FakeNative native = _FakeNative();
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native, onLog: log);
    final File plain = plainFile(100);
    final Uint8List key = service.generateKey();
    final Uint8List longIv = Uint8List(16);
    final SymmetricEncryptionResult sealed = await service.encryptFile(plain, '${dir.path}/sealed', key, longIv);
    await service.decryptFile(sealed.encryptedFile, '${dir.path}/opened', key, longIv, sealed.authTag);
    expect(native.encryptCalls + native.decryptCalls, 0);
    expect(logs.where((String l) => l.contains('native self-test')), isEmpty);
  });

  test('a native tag of the wrong length is not trusted', () async {
    final _ShortTagNative native = _ShortTagNative(_FakeNative());
    final AesGcmEncryptionService service = AesGcmEncryptionService(nativeCipher: native, onLog: log);
    final File plain = plainFile(64);
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();
    final SymmetricEncryptionResult sealed = await service.encryptFile(plain, '${dir.path}/sealed', key, iv);
    expect(sealed.authTag, (await dartSeal(plain, key, iv)).authTag);
  });

  test('without a native cipher nothing changes', () async {
    final AesGcmEncryptionService service = AesGcmEncryptionService(onLog: log);
    final File plain = plainFile(100);
    final Uint8List key = service.generateKey();
    final Uint8List iv = service.generateIV();
    final SymmetricEncryptionResult sealed = await service.encryptFile(plain, '${dir.path}/sealed', key, iv);
    await service.decryptFile(sealed.encryptedFile, '${dir.path}/opened', key, iv, sealed.authTag);
    expect(logs.where((String l) => l.contains('isolate done backend=dart')), hasLength(2));
    expect(logs.where((String l) => l.contains('backend=native') || l.contains('self-test')), isEmpty);
  });
}

/// Passes the self-test, then returns a truncated tag for user files.
class _ShortTagNative implements NativeFileCipher {
  _ShortTagNative(this._inner);

  final _FakeNative _inner;

  @override
  String get name => 'short-tag';

  @override
  Future<Uint8List> encryptFile({
    required String inputPath,
    required String outputPath,
    required Uint8List key,
    required Uint8List iv,
  }) async {
    final Uint8List tag = await _inner.encryptFile(inputPath: inputPath, outputPath: outputPath, key: key, iv: iv);
    return outputPath.contains('.aes-gcm-self-test-') ? tag : tag.sublist(0, 12);
  }

  @override
  Future<void> decryptFile({
    required String inputPath,
    required String outputPath,
    required Uint8List key,
    required Uint8List iv,
    required Uint8List authTag,
  }) => _inner.decryptFile(inputPath: inputPath, outputPath: outputPath, key: key, iv: iv, authTag: authTag);
}
