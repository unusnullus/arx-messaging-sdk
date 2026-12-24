import 'dart:io';
import 'dart:typed_data';

import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:signal_crypto/src/persistence/signal_key_cipher.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/persistence/signal_key_store_paths.dart';
import 'package:signal_crypto/src/persistence/signal_store_migrator.dart';
import 'package:sqlite3/sqlite3.dart';
import 'package:test/test.dart';

import '../support/sqlcipher_support.dart';
import '../support/store_fixtures.dart';

Future<Future<void> Function()?> _lease() async => () async {};

void main() {
  useSqlCipher();

  late Directory dir;
  late String base;
  late SignalKeyStorePaths paths;

  setUp(() {
    dir = Directory.systemTemp.createTempSync('signal_store_');
    base = '${dir.path}/signal_keys.db';
    paths = SignalKeyStorePaths(base);
  });
  tearDown(() => dir.deleteSync(recursive: true));

  List<String> content(String path, {bool keyed = false}) {
    final Database db = sqlite3.open(path);
    try {
      if (keyed) {
        applySignalKeyCipher(db, testCipher());
      }
      return contentOf(db);
    } finally {
      db.dispose();
    }
  }

  Map<String, List<int>> bytes() => <String, List<int>>{
    for (final FileSystemEntity entity in dir.listSync())
      // An empty -wal or a -shm may appear beside a database that was read.
      if (entity is File && !entity.path.endsWith('-shm') && entity.lengthSync() > 0)
        entity.uri.pathSegments.last: entity.readAsBytesSync(),
  };

  Future<SignalStoreMigrationResult> migrate({Duration budget = const Duration(seconds: 10), bool Function()? isCancelled}) =>
      SignalStoreMigrator.migrate(base, testCipher(), acquireLease: _lease, budget: budget, isCancelled: isCancelled);

  Matcher fails(SignalKeyStoreFailure failure) =>
      throwsA(isA<SignalKeyStoreException>().having((SignalKeyStoreException e) => e.failure, 'failure', failure));

  group('conversion', () {
    test('keeps schema, rows, triggers, indexes and user_version and leaves no plaintext', () async {
      createPlainStore(base);
      final List<String> before = content(base);
      expect(filesContaining(dir, marker), isNotEmpty, reason: 'the scan must be able to find it');

      expect(await migrate(), SignalStoreMigrationResult.converted);

      expect(paths.kind, SignalKeyStoreKind.encrypted);
      expect(paths.isBaseRetired, isTrue);
      expect(filesContaining(dir, marker), isEmpty);
      expect(File(paths.temporaryPath).existsSync(), isFalse);
      final List<int> header = File(paths.encryptedPath).readAsBytesSync().sublist(0, 16);
      expect(String.fromCharCodes(header), 'SQLite format 3\u0000', reason: 'the 32 header bytes stay plaintext');
      expect(content(paths.encryptedPath, keyed: true), before);
      final Database db = sqlite3.open(paths.encryptedPath);
      addTearDown(db.dispose);
      applySignalKeyCipher(db, testCipher());
      expect(db.select('PRAGMA journal_mode').first.columnAt(0), 'wal');
    });

    test('takes the rows still in the WAL of a live idle handle', () async {
      createPlainStore(base);
      final Database idle = sqlite3.open(base);
      addTearDown(idle.dispose);
      idle.execute('PRAGMA wal_autocheckpoint = 0');
      idle.execute("INSERT INTO CypherKey VALUES ('late', 'SESSION', x'01')");

      expect(await migrate(), SignalStoreMigrationResult.converted);

      expect(content(paths.encryptedPath, keyed: true).join(), contains('late'));
    });

    test('a second run is alreadyEncrypted and changes nothing', () async {
      createPlainStore(base);
      await migrate();
      final Map<String, List<int>> before = bytes();
      expect(await migrate(), SignalStoreMigrationResult.alreadyEncrypted);
      expect(bytes()[paths.encryptedPath.split('/').last], before[paths.encryptedPath.split('/').last]);
    });

    test('nothing to convert, lease held elsewhere', () async {
      expect(await migrate(), SignalStoreMigrationResult.noStore);
      expect(dir.listSync(), isEmpty);
      createPlainStore(base);
      final Map<String, List<int>> before = bytes();
      expect(
        await SignalStoreMigrator.migrate(base, testCipher(), acquireLease: () async => null),
        SignalStoreMigrationResult.leaseUnavailable,
      );
      expect(bytes(), before);
    });

    test('out of budget or cancelled leaves a writable plaintext store', () async {
      createPlainStore(base);
      expect(await migrate(budget: Duration.zero), SignalStoreMigrationResult.outOfTime);
      expect(await migrate(isCancelled: () => true), SignalStoreMigrationResult.outOfTime);
      expect(paths.kind, SignalKeyStoreKind.plaintext);
      expect(File(paths.temporaryPath).existsSync(), isFalse);
      final Database db = sqlite3.open(base);
      addTearDown(db.dispose);
      db.execute("INSERT INTO CypherKey VALUES ('after', 'SESSION', x'01')");
    });

    test('a reader inside a transaction stops it without a fence', () async {
      createPlainStore(base);
      final Database reader = sqlite3.open(base);
      reader.execute('BEGIN');
      reader.select('SELECT count(*) FROM CypherKey');
      await expectLater(migrate(), fails(SignalKeyStoreFailure.inUse));
      reader.execute('COMMIT');
      reader.execute("INSERT INTO CypherKey VALUES ('after', 'SESSION', x'01')");
      reader.dispose();
      expect(paths.kind, SignalKeyStoreKind.plaintext);
      expect(File(paths.temporaryPath).existsSync(), isFalse);
    });

    test('an encrypted name that appears meanwhile is never overwritten', () async {
      createPlainStore(base);
      await expectLater(
        SignalStoreMigrator.migrate(
          base,
          testCipher(),
          acquireLease: _lease,
          onStep: (SignalStoreMigrationStep step) {
            if (step == SignalStoreMigrationStep.checkpointed) {
              File(paths.encryptedPath).writeAsStringSync('someone else');
            }
          },
        ),
        fails(SignalKeyStoreFailure.conversionFailed),
      );
      expect(File(paths.encryptedPath).readAsStringSync(), 'someone else');
      expect(content(base).length, greaterThan(200));
    });

    test('a damaged or newer source is refused and untouched', () async {
      createPlainStore(base);
      final Database db = sqlite3.open(base);
      db.execute('PRAGMA user_version = 2');
      db.dispose();
      final Map<String, List<int>> before = bytes();
      await expectLater(migrate(), fails(SignalKeyStoreFailure.unsupportedSchema));
      expect(File(base).readAsBytesSync(), before['signal_keys.db']);
    });

    test('the fence rejects every row write and is cleared only without an encrypted file', () async {
      createPlainStore(base);
      final Database stale = sqlite3.open(base);
      addTearDown(stale.dispose);
      final List<Object> results = <Object>[];
      await SignalStoreMigrator.migrate(
        base,
        testCipher(),
        acquireLease: _lease,
        onStep: (SignalStoreMigrationStep step) {
          if (step != SignalStoreMigrationStep.checkpointed) {
            return;
          }
          for (final String sql in <String>[
            "INSERT INTO CypherKey VALUES ('n', 'SESSION', x'01')",
            "INSERT OR REPLACE INTO CypherKey VALUES ('id1', 'SESSION', x'01')",
            "UPDATE CypherKey SET key = x'02' WHERE id = 'id1'",
            "DELETE FROM CypherKey WHERE id = 'id1'",
            "INSERT INTO SignalKeyMigration VALUES ('a', 'b', 'c')",
          ]) {
            try {
              stale.execute(sql);
              results.add('accepted: $sql');
            } on SqliteException catch (e) {
              results.add(e.message);
            }
          }
        },
      );
      expect(results, List<String>.filled(5, 'signal_store_migrating'));
      expect(await SignalStoreMigrator.clearStaleFence(base, acquireLease: _lease), isFalse);
    });

    test('a wrong key on resume touches nothing', () async {
      createPlainStore(base);
      await expectLater(
        SignalStoreMigrator.migrate(
          base,
          testCipher(),
          acquireLease: _lease,
          onStep: (SignalStoreMigrationStep step) {
            if (step == SignalStoreMigrationStep.renamed) {
              throw const SignalKeyStoreException(SignalKeyStoreFailure.conversionFailed);
            }
          },
        ),
        fails(SignalKeyStoreFailure.conversionFailed),
      );
      expect(paths.isBaseTombstone, isFalse);
      final Map<String, List<int>> before = bytes();
      await expectLater(
        SignalStoreMigrator.migrate(base, testCipher(keyByte: 1), acquireLease: _lease),
        fails(SignalKeyStoreFailure.wrongKey),
      );
      expect(bytes(), before);
      expect(await migrate(), SignalStoreMigrationResult.alreadyEncrypted);
      expect(paths.isBaseRetired, isTrue);
    });
  }, skip: sqlCipherMissing);

  group('keyed open', () {
    test('creates an encrypted store, retires the base name, and reads it back', () async {
      final SignalKeyDatabase db = await SignalKeyDatabase.open(base, cipher: testCipher(), createIfMissing: true);
      await db.dao.insert(CypherKeyEntity(id: 'a', type: CypherKeyType.session, key: Uint8List.fromList(marker.codeUnits)));
      expect(db.isEncrypted, isTrue);
      expect(db.path, paths.encryptedPath);
      expect(filesContaining(dir, marker), isEmpty, reason: 'nor in the WAL');
      expect(await SignalKeyDatabase.closeForPath(base), 1);
      expect(paths.isBaseRetired, isTrue);

      final SignalKeyDatabase again = await SignalKeyDatabase.open(base, cipher: testCipher());
      addTearDown(again.close);
      expect(await again.dao.selectByIdAndType('a', CypherKeyType.session), isNotEmpty);
    });

    test('does not create without being asked', () async {
      await expectLater(SignalKeyDatabase.open(base, cipher: testCipher()), fails(SignalKeyStoreFailure.storeMissing));
      await expectLater(SignalKeyDatabase.open(base, createIfMissing: false), fails(SignalKeyStoreFailure.storeMissing));
      expect(dir.listSync(), isEmpty);
    });

    test('a store not converted yet opens without the key', () async {
      createPlainStore(base);
      final SignalKeyDatabase db = await SignalKeyDatabase.open(base, cipher: testCipher());
      addTearDown(db.close);
      expect(db.isEncrypted, isFalse);
      expect(db.path, base);
    });

    test('each mismatch is its own error and changes nothing', () async {
      createPlainStore(base);
      await migrate();
      final Map<String, List<int>> before = bytes();
      await expectLater(SignalKeyDatabase.open(base), fails(SignalKeyStoreFailure.encryptedWithoutKey));
      await expectLater(SignalKeyDatabase.open(base, readOnly: true), fails(SignalKeyStoreFailure.encryptedWithoutKey));
      await expectLater(SignalKeyDatabase.open(base, cipher: testCipher(keyByte: 1)), fails(SignalKeyStoreFailure.wrongKey));
      await expectLater(SignalKeyDatabase.open(base, cipher: testCipher(saltByte: 1)), fails(SignalKeyStoreFailure.wrongKey));
      expect(bytes(), before);

      // The encrypted file is gone: the tombstone alone never becomes a store.
      File(paths.encryptedPath).deleteSync();
      await expectLater(SignalKeyDatabase.open(base), fails(SignalKeyStoreFailure.storeUnreadable));
      await expectLater(SignalKeyDatabase.open(base, cipher: testCipher()), fails(SignalKeyStoreFailure.storeUnreadable));
      expect(paths.isBaseRetired, isTrue);

      createPlainStore(paths.encryptedPath);
      await expectLater(SignalKeyDatabase.open(base, cipher: testCipher()), fails(SignalKeyStoreFailure.plaintextWithKey));
    });

    test('no key material in errors', () async {
      createPlainStore(base);
      await migrate();
      try {
        await SignalKeyDatabase.open(base, cipher: testCipher(keyByte: 0x5a));
        fail('expected');
      } on SignalKeyStoreException catch (e) {
        expect('$e ${testCipher()}', isNot(anyOf(contains('5a5a'), contains('cdcd'), contains('PRAGMA'))));
      }
      expect(() => SignalKeyCipher(key: Uint8List(31), salt: Uint8List(16)), throwsArgumentError);
    });
  }, skip: sqlCipherMissing);
}
