import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:signal_crypto/src/persistence/cypher_key_dao.dart';
import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:sqlite3/common.dart';
import 'package:sqlite_async/sqlite_async.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

void main() {
  late SignalKeyDatabase db;
  late CypherKeyDao dao;

  setUp(() async {
    db = await openTestDatabase();
    dao = db.dao;
  });

  tearDown(() async {
    await db.close();
  });

  group('CypherKeyDao', () {
    test('insert and select by id and type', () async {
      final Uint8List data = Uint8List.fromList(<int>[1, 2, 3]);
      await dao.insert(CypherKeyEntity(id: '100', type: CypherKeyType.preKey, key: data));

      final ResultSet rows = await dao.selectByIdAndType('100', CypherKeyType.preKey);
      expect(rows.length, equals(1));
      expect(rows.first['id'], equals('100'));
      expect(rows.first['type'], equals('PRE_KEY'));
      expect(rows.first['key'], equals(data));
    });

    test('insert replaces existing key with same id+type', () async {
      final Uint8List original = Uint8List.fromList(<int>[10, 20]);
      final Uint8List updated = Uint8List.fromList(<int>[30, 40]);

      await dao.insert(CypherKeyEntity(id: 'sess-1', type: CypherKeyType.session, key: original));
      await dao.insert(CypherKeyEntity(id: 'sess-1', type: CypherKeyType.session, key: updated));

      final ResultSet rows = await dao.selectByIdAndType('sess-1', CypherKeyType.session);
      expect(rows.length, equals(1));
      expect(rows.first['key'], equals(updated));
    });

    test('selectByType returns all rows of that type', () async {
      await dao.insert(CypherKeyEntity(id: '1', type: CypherKeyType.signedPreKey, key: Uint8List.fromList(<int>[1])));
      await dao.insert(CypherKeyEntity(id: '2', type: CypherKeyType.signedPreKey, key: Uint8List.fromList(<int>[2])));
      await dao.insert(CypherKeyEntity(id: '3', type: CypherKeyType.preKey, key: Uint8List.fromList(<int>[3])));

      final ResultSet rows = await dao.selectByType(CypherKeyType.signedPreKey);
      expect(rows.length, equals(2));
    });

    test('deleteByIdAndType removes only matching row', () async {
      await dao.insert(CypherKeyEntity(id: 'addr-5', type: CypherKeyType.preKey, key: Uint8List.fromList(<int>[5])));
      await dao.insert(CypherKeyEntity(id: 'addr-5', type: CypherKeyType.identity, key: Uint8List.fromList(<int>[6])));

      await dao.deleteByIdAndType('addr-5', CypherKeyType.preKey);

      expect((await dao.selectByIdAndType('addr-5', CypherKeyType.preKey)).length, equals(0));
      expect((await dao.selectByIdAndType('addr-5', CypherKeyType.identity)).length, equals(1));
    });

    test('deleteById removes all types for that id', () async {
      await dao.insert(CypherKeyEntity(id: 'addr-7', type: CypherKeyType.preKey, key: Uint8List.fromList(<int>[1])));
      await dao.insert(CypherKeyEntity(id: 'addr-7', type: CypherKeyType.session, key: Uint8List.fromList(<int>[2])));

      await dao.deleteById('addr-7');

      expect((await dao.selectByIdAndType('addr-7', CypherKeyType.preKey)).length, equals(0));
      expect((await dao.selectByIdAndType('addr-7', CypherKeyType.session)).length, equals(0));
    });

    test('deleteAll wipes every row across all key types', () async {
      await dao.insert(CypherKeyEntity(id: '__local__', type: CypherKeyType.identity, key: Uint8List.fromList(<int>[1])));
      await dao.insert(CypherKeyEntity(id: 'peer-1', type: CypherKeyType.identity, key: Uint8List.fromList(<int>[2])));
      await dao.insert(CypherKeyEntity(id: 'peer-1', type: CypherKeyType.session, key: Uint8List.fromList(<int>[3])));
      await dao.insert(CypherKeyEntity(id: '7', type: CypherKeyType.preKey, key: Uint8List.fromList(<int>[4])));
      await dao.insert(CypherKeyEntity(id: '1', type: CypherKeyType.signedPreKey, key: Uint8List.fromList(<int>[5])));

      await dao.deleteAll();

      expect((await dao.selectByType(CypherKeyType.identity)).length, equals(0));
      expect((await dao.selectByType(CypherKeyType.session)).length, equals(0));
      expect((await dao.selectByType(CypherKeyType.preKey)).length, equals(0));
      expect((await dao.selectByType(CypherKeyType.signedPreKey)).length, equals(0));
    });

    test('deleteAll on empty table is a no-op', () async {
      await dao.deleteAll();
      expect((await dao.selectByType(CypherKeyType.preKey)).length, equals(0));
    });

    test('deleteAll preserves the schema for fresh inserts', () async {
      await dao.insert(CypherKeyEntity(id: 'sess-x', type: CypherKeyType.session, key: Uint8List.fromList(<int>[9])));
      await dao.deleteAll();

      await dao.insert(CypherKeyEntity(id: 'sess-y', type: CypherKeyType.session, key: Uint8List.fromList(<int>[10])));
      final ResultSet rows = await dao.selectByIdAndType('sess-y', CypherKeyType.session);
      expect(rows.length, equals(1));
    });

    test('selectLastPreKeyId returns max id or null', () async {
      final Row row = await dao.selectLastPreKeyId();
      expect(row['id'], isNull);

      await dao.insert(CypherKeyEntity(id: '10', type: CypherKeyType.preKey, key: Uint8List.fromList(<int>[1])));
      await dao.insert(CypherKeyEntity(id: '42', type: CypherKeyType.preKey, key: Uint8List.fromList(<int>[2])));

      final Row row2 = await dao.selectLastPreKeyId();
      expect(row2['id'], equals(42));
    });
  });

  // PRD-SC-01 §B7 — `SignalKeyDatabase.fromConnection` is documented for
  // tests that wire in a pre-built `SqliteDatabase`. It must run the
  // schema migration so the DAO is usable without the caller doing extra
  // setup.
  //
  // KNOWN DOC INCONSISTENCY (PRD-SC-01 Risk 5): the docstring on
  // `SignalKeyDatabase.fromConnection` says "The caller is responsible for
  // running the migration" but the implementation calls `_migrate()`
  // unconditionally. A lib-side doc fix is out of scope for this PRD;
  // the assertions below pin the actual implementation behaviour.
  //
  // Note on `:memory:` vs temp file: `sqlite_async` uses a connection
  // pool whose workers each see their own private in-memory database, so
  // a `:memory:` path here would lose state between writes and reads.
  // We use a temp file (mirroring `openTestDatabase`) to get a single
  // shared backing store.
  group('SignalKeyDatabase schema version', () {
    test('upgrades unversioned keys without modifying their bytes, then reopens', () async {
      final Directory dir = await Directory.systemTemp.createTemp('signal-v0-upgrade-');
      final String path = '${dir.path}/signal_keys.db';
      final SqliteDatabase legacy = SqliteDatabase(path: path);
      await legacy.execute('CREATE TABLE CypherKey (id TEXT NOT NULL, type TEXT NOT NULL, key BLOB NOT NULL, PRIMARY KEY(id, type))');
      for (final String type in <String>['IDENTITY', 'SESSION', 'IDENTITY_DECISION']) {
        await legacy.execute('INSERT INTO CypherKey VALUES (?, ?, ?)', <Object?>[
          'peer',
          type,
          Uint8List.fromList(<int>[1, 2, 3]),
        ]);
      }
      expect((await legacy.get('PRAGMA user_version')).columnAt(0), 0);
      await legacy.close();
      for (int attempt = 0; attempt < 2; attempt++) {
        final SignalKeyDatabase upgraded = await SignalKeyDatabase.open(path);
        try {
          expect((await upgraded.connection.get('PRAGMA user_version')).columnAt(0), 1);
          expect(await upgraded.connection.getAll('SELECT * FROM SignalKeyMigration'), isEmpty);
          final ResultSet keys = await upgraded.connection.getAll('SELECT * FROM CypherKey');
          expect(keys, hasLength(3));
          for (final Row row in keys) {
            expect(row['key'], <int>[1, 2, 3]);
          }
        } finally {
          await upgraded.close();
        }
      }
      await dir.delete(recursive: true);
    });

    test('unknown future schema is refused without registering or changing it', () async {
      final Directory dir = await Directory.systemTemp.createTemp('signal-future-schema-');
      final String path = '${dir.path}/signal_keys.db';
      final SqliteDatabase future = SqliteDatabase(path: path);
      await future.execute('PRAGMA user_version = 2');
      await future.close();
      final int live = SignalKeyDatabase.liveInstanceCount;
      await expectLater(SignalKeyDatabase.open(path), throwsStateError);
      expect(SignalKeyDatabase.liveInstanceCount, live);
      final SqliteDatabase check = SqliteDatabase(path: path);
      try {
        // Open the file through its writer before borrowing a reader.
        await check.execute('SELECT 1');
        expect((await check.get('PRAGMA user_version')).columnAt(0), 2);
        expect(await check.getAll("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'SignalKeyMigration'"), isEmpty);
      } finally {
        await check.close();
        await dir.delete(recursive: true);
      }
    });
  });

  group('SignalKeyDatabase.fromConnection', () {
    test('migrates the schema and returns a usable DAO', () async {
      final String path = _tempDbPath('from_connection_a');
      final SqliteDatabase rawDb = SqliteDatabase(path: path);
      addTearDown(() async {
        final File f = File(path);
        if (f.existsSync()) f.deleteSync();
      });

      final SignalKeyDatabase wrapped = await SignalKeyDatabase.fromConnection(rawDb);
      addTearDown(wrapped.close);

      // CypherKey table exists immediately — no caller-side migration needed.
      await wrapped.dao.insert(CypherKeyEntity(id: 'sess-1', type: CypherKeyType.session, key: Uint8List.fromList(<int>[7, 8, 9])));

      final ResultSet rows = await wrapped.dao.selectByIdAndType('sess-1', CypherKeyType.session);
      expect(rows.length, equals(1));
      expect(rows.first['key'], equals(Uint8List.fromList(<int>[7, 8, 9])));
    });

    test('shares state with the provided connection (writes are visible via the same connection)', () async {
      final String path = _tempDbPath('from_connection_b');
      final SqliteDatabase rawDb = SqliteDatabase(path: path);
      addTearDown(() async {
        final File f = File(path);
        if (f.existsSync()) f.deleteSync();
      });

      final SignalKeyDatabase wrapped = await SignalKeyDatabase.fromConnection(rawDb);
      addTearDown(wrapped.close);

      await wrapped.dao.insert(CypherKeyEntity(id: 'shared', type: CypherKeyType.identity, key: Uint8List.fromList(<int>[42])));

      // Reading via the wrapped connection getter sees the same row.
      final ResultSet rows = await wrapped.connection.getAll('SELECT * FROM CypherKey WHERE id = ? AND type = ?', <Object?>[
        'shared',
        CypherKeyType.identity.value,
      ]);
      expect(rows.length, equals(1));
    });
  });
}

String _tempDbPath(String tag) {
  final int stamp = DateTime.now().microsecondsSinceEpoch;
  final int rand = Random().nextInt(100000);
  return '${Directory.systemTemp.path}/signal_test_${tag}_${stamp}_$rand.db';
}
