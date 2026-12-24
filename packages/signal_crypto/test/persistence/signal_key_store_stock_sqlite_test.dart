import 'dart:io';
import 'dart:typed_data';

import 'package:signal_crypto/src/persistence/signal_key_cipher.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/persistence/signal_key_store_paths.dart';
import 'package:signal_crypto/src/persistence/signal_store_migrator.dart';
import 'package:sqlite3/sqlite3.dart';
import 'package:test/test.dart';

import '../support/store_fixtures.dart';

/// The library of this isolate is the host's stock SQLite.
void main() {
  late Directory dir;
  late String base;
  SignalKeyCipher cipher() => SignalKeyCipher(key: Uint8List(32), salt: Uint8List(16));

  setUp(() {
    dir = Directory.systemTemp.createTempSync('signal_store_stock_');
    base = '${dir.path}/signal_keys.db';
  });
  tearDown(() => dir.deleteSync(recursive: true));

  Matcher fails(SignalKeyStoreFailure failure) =>
      throwsA(isA<SignalKeyStoreException>().having((SignalKeyStoreException e) => e.failure, 'failure', failure));

  test('a cipher without SQLCipher fails closed and writes nothing', () async {
    final Database probe = sqlite3.openInMemory();
    addTearDown(probe.dispose);
    expect(probe.select('PRAGMA cipher_version'), isEmpty, reason: 'precondition: stock SQLite');

    await expectLater(
      SignalKeyDatabase.open(base, cipher: cipher(), createIfMissing: true),
      fails(SignalKeyStoreFailure.cipherUnavailable),
    );
    expect(dir.listSync(), isEmpty);

    createPlainStore(base);
    final List<int> before = File(base).readAsBytesSync();
    await expectLater(SignalKeyDatabase.open(base, cipher: cipher()), fails(SignalKeyStoreFailure.cipherUnavailable));
    await expectLater(
      SignalStoreMigrator.migrate(base, cipher(), acquireLease: () async => () async {}),
      fails(SignalKeyStoreFailure.cipherUnavailable),
    );
    expect(File(base).readAsBytesSync(), before);
    expect(SignalKeyStorePaths(base).kind, SignalKeyStoreKind.plaintext);
  });

  test('without a cipher the store opens and is created as before', () async {
    final SignalKeyDatabase db = await SignalKeyDatabase.open(base);
    addTearDown(db.close);
    expect(db.path, base);
    expect(db.isEncrypted, isFalse);
    expect(dir.listSync().map((FileSystemEntity e) => e.uri.pathSegments.last), everyElement(startsWith('signal_keys.db')));
  });

  test('names', () {
    final SignalKeyStorePaths paths = SignalKeyStorePaths('/a/signal_keys_7.db');
    expect(paths.encryptedPath, '/a/signal_keys_7.enc.db');
    expect(paths.temporaryPath, '/a/signal_keys_7.enc-tmp');
    expect(SignalKeyStorePaths(paths.encryptedPath).basePath, paths.basePath);
    expect(
      paths.allPaths,
      containsAll(<String>[paths.basePath, '${paths.basePath}-shm', '${paths.encryptedPath}-wal', paths.temporaryPath]),
    );
  });
}
