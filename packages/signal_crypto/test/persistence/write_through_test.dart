import 'dart:io';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto_stores.dart' show WriteThroughProtocolStore, writeThroughOf;
import 'package:signal_crypto/src/persistence/cypher_key_dao.dart';
import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/store_impl/sqlite_protocol_store.dart';
import 'package:signal_crypto/testing.dart';
import 'package:sqlite3/common.dart';
import 'package:sqlite_async/sqlite_async.dart';
import 'package:test/test.dart';

/// AM-5305 — committed keys are on the storage device, not only with the system: SQLite is asked for it, and nothing else changes.
void main() {
  setUpAll(ensureSignalRustLoaded);

  test('a commit of its own that is synced, and the connection as it was before', () async {
    final _Statements db = _Statements(<String, int>{'synchronous': 1, 'fullfsync': 0, 'user_version': 1});
    await CypherKeyDao(_Connection(db)).writeThrough();
    expect(db.log, <String>[
      'lock',
      'PRAGMA synchronous = FULL',
      'PRAGMA fullfsync = ON',
      'BEGIN IMMEDIATE',
      'PRAGMA user_version = 1',
      'COMMIT',
      'PRAGMA synchronous = 1',
      'PRAGMA fullfsync = 0',
      'unlock',
    ]);
  });

  test('the connection is as before also when the commit fails', () async {
    final _Statements db = _Statements(<String, int>{'synchronous': 1, 'fullfsync': 0, 'user_version': 1}, isFull: true);
    await expectLater(CypherKeyDao(_Connection(db)).writeThrough(), throwsA(anything));
    expect(db.log.sublist(db.log.length - 5), <String>['COMMIT', 'ROLLBACK', 'PRAGMA synchronous = 1', 'PRAGMA fullfsync = 0', 'unlock']);
  });

  group('on a real store', () {
    late Directory dir;
    late SignalKeyDatabase db;

    setUp(() async {
      dir = Directory.systemTemp.createTempSync('write_through_');
      db = await SignalKeyDatabase.open('${dir.path}/signal_keys.db');
      await db.dao.insert(CypherKeyEntity(id: 'peer', type: CypherKeyType.session, key: Uint8List.fromList(<int>[1, 2, 3])));
    });
    tearDown(() async {
      await db.close();
      dir.deleteSync(recursive: true);
    });

    Future<Object?> ask(String pragma) => db.connection.writeLock((SqliteWriteContext c) async => (await c.get(pragma)).columnAt(0));

    test('a page is written each time, so there is something to sync, and nothing changes', () async {
      final File wal = File('${dir.path}/signal_keys.db-wal');
      final Object? synchronous = await ask('PRAGMA synchronous');
      for (int i = 0; i < 3; i++) {
        final int before = wal.lengthSync();
        await db.dao.writeThrough();
        expect(wal.lengthSync(), greaterThan(before));
      }
      expect(await ask('PRAGMA user_version'), 1);
      expect(await ask('PRAGMA synchronous'), synchronous);
      expect((await db.dao.selectByIdAndType('peer', CypherKeyType.session)).single['key'], <int>[1, 2, 3]);
    });

    test('it waits for a running Signal transaction and covers it; inside one it is an error', () async {
      bool isDone = false;
      final Future<void> running = db.dao.runTransaction(() async {
        await expectLater(db.dao.writeThrough(), throwsStateError);
        await Future<void>.delayed(const Duration(milliseconds: 100));
        isDone = true;
      });
      await Future<void>.delayed(const Duration(milliseconds: 20));
      await db.dao.writeThrough();
      expect(isDone, isTrue);
      await running;
    });

    test('the protocol store offers it, a store in memory has none', () async {
      final SqliteProtocolStore store = SqliteProtocolStore(dao: db.dao, localRegistrationId: 1);
      expect(store, isA<WriteThroughProtocolStore>());
      final int before = File('${dir.path}/signal_keys.db-wal').lengthSync();
      await writeThroughOf(store)!();
      expect(File('${dir.path}/signal_keys.db-wal').lengthSync(), greaterThan(before));
      expect(writeThroughOf(InMemoryProtocolStore(identityKeyPair: generateIdentityKeyPair(), localAddressId: 1)), isNull);
    });
  });
}

/// A connection that only notes what it is told.
class _Statements implements CommonDatabase {
  _Statements(this._values, {this.isFull = false});
  final Map<String, int> _values;
  final bool isFull;
  final List<String> log = <String>[];

  @override
  bool autocommit = true;

  @override
  ResultSet select(String sql, [List<Object?> parameters = const <Object?>[]]) => ResultSet(
    <String>['value'],
    null,
    <List<Object?>>[
      <Object?>[_values[sql.split(' ').last]],
    ],
  );

  @override
  void execute(String sql, [List<Object?> parameters = const <Object?>[]]) {
    log.add(sql);
    if (sql.startsWith('BEGIN')) autocommit = false;
    if (sql == 'COMMIT' && isFull) throw StateError('disk full');
    if (sql == 'COMMIT' || sql == 'ROLLBACK') autocommit = true;
  }

  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}

class _Connection implements SqliteConnection, SqliteWriteContext {
  _Connection(this._db);
  final _Statements _db;

  @override
  Future<T> writeLock<T>(Future<T> Function(SqliteWriteContext tx) callback, {Duration? lockTimeout, String? debugContext}) async {
    _db.log.add('lock');
    try {
      return await callback(this);
    } finally {
      _db.log.add('unlock');
    }
  }

  @override
  Future<T> computeWithDatabase<T>(Future<T> Function(CommonDatabase db) compute) => compute(_db);

  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}
