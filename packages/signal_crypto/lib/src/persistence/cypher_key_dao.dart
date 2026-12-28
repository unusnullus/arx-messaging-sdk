import 'dart:async';

import 'package:signal_crypto/src/persistence/legacy_signal_import_exception.dart';
import 'package:sqlite3/common.dart';
import 'package:sqlite_async/sqlite_async.dart';

import 'cypher_key_entity.dart';
import 'signal_key_activity_watch.dart';

const String _table = 'CypherKey';
const String _colId = 'id';
const String _colType = 'type';
const String _colKey = 'key';

/// The only row types a legacy (pre-package) database can hold.
const Set<CypherKeyType> _legacyImportTypes = <CypherKeyType>{
  CypherKeyType.identity,
  CypherKeyType.session,
  CypherKeyType.preKey,
  CypherKeyType.signedPreKey,
};

/// Data-access object for the CypherKey table inside the signal-only database.
///
/// Operates directly on a [SqliteConnection] — no app-layer wrappers.
class CypherKeyDao {
  final SqliteConnection _db;
  final Object _transactionKey = Object();

  SqliteWriteContext get _access {
    final _ProtocolTransaction? scope = Zone.current[_transactionKey] as _ProtocolTransaction?;
    if (scope == null) return _db;
    if (!scope.active) throw StateError('Signal transaction scope has expired');
    return scope.context;
  }

  /// BEGIN IMMEDIATE precedes the first protocol read. Every awaited DAO call
  /// in this async scope uses the same writer, including identity and prekeys.
  /// The per-instance zone key isolates accounts and preserves store decorators.
  Future<T> runTransaction<T>(Future<T> Function() operation) async {
    if (Zone.current[_transactionKey] != null) {
      throw StateError('Signal transactions must not be nested');
    }
    final int watchId = SignalKeyActivityWatch.note('runTransaction', mutating: true);
    try {
      return await _redactSql(
        () => _db.writeTransaction((SqliteWriteContext tx) async {
          final _ProtocolTransaction scope = _ProtocolTransaction(tx);
          try {
            return await runZoned(operation, zoneValues: <Object, Object>{_transactionKey: scope});
          } finally {
            scope.active = false;
          }
        }),
      );
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  /// AM-5305 — forces everything committed so far to the storage device.
  ///
  /// The connection runs WAL with `synchronous = NORMAL`: a commit is only handed to the system. A commit with FULL syncs the
  /// WAL, and with it every commit before. This one rewrites the schema version as it is, which writes a page and changes nothing.
  /// `fullfsync` matters on Apple systems only, where a plain sync ends in the drive's cache.
  Future<void> writeThrough() async {
    if (Zone.current[_transactionKey] != null) throw StateError('writeThrough must not run inside a Signal transaction');
    final int watchId = SignalKeyActivityWatch.note('writeThrough', mutating: true);
    try {
      await _redactSql(() => _db.writeLock((SqliteWriteContext writer) => writer.computeWithDatabase(_writeThrough)));
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  /// On the database's isolate in one piece, not statement by statement with a wait for each.
  static Future<void> _writeThrough(CommonDatabase db) async {
    final int synchronous = db.select('PRAGMA synchronous').single.columnAt(0) as int;
    final int fullfsync = db.select('PRAGMA fullfsync').single.columnAt(0) as int;
    try {
      db
        ..execute('PRAGMA synchronous = FULL')
        ..execute('PRAGMA fullfsync = ON')
        ..execute('BEGIN IMMEDIATE');
      final int version = db.select('PRAGMA user_version').single.columnAt(0) as int;
      db
        ..execute('PRAGMA user_version = $version')
        ..execute('COMMIT');
    } finally {
      if (!db.autocommit) db.execute('ROLLBACK');
      db
        ..execute('PRAGMA synchronous = $synchronous')
        ..execute('PRAGMA fullfsync = $fullfsync');
    }
  }

  CypherKeyDao(this._db);

  /// Business outbox only: borrow THIS database's already opened transaction
  /// without opening/nesting another one. The owner pairs ciphertext journal
  /// and protocol writes before that transaction commits. This is a storage
  /// scope, never account/trust authority. Ordinary protocol APIs are unchanged.
  Future<T> withBusinessTransaction<T>(SqliteWriteContext transaction, Future<T> Function(CypherKeyDao scoped) operation) async {
    if (Zone.current[_transactionKey] != null) throw StateError('Signal transactions must not be nested');
    final _ProtocolTransaction scope = _ProtocolTransaction(transaction);
    try {
      return await runZoned(() => operation(this), zoneValues: <Object, Object>{_transactionKey: scope});
    } finally {
      scope.active = false;
    }
  }

  Future<void> insert(CypherKeyEntity entity) async {
    final int watchId = SignalKeyActivityWatch.note('insert', mutating: true);
    try {
      await _redactSql(
        () => _access.execute('INSERT OR REPLACE INTO $_table ($_colId, $_colType, $_colKey) VALUES (?, ?, ?)', <Object?>[
          entity.id,
          entity.type.value,
          entity.key,
        ]),
      );
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  /// Commits a legacy snapshot and its receipt in one destination transaction.
  /// The caller holds the source DB's write transaction until source cleanup.
  /// Lock order is source app DB, then Signal DB. [readKeys] may only read the
  /// source context; it must not re-enter this destination connection.
  ///
  /// Only an empty destination without a receipt can be imported. Existing
  /// unreceipted state could be live or a partial old import; guessing would
  /// overwrite trust or resurrect consumed keys. A matching receipt skips
  /// [readKeys] entirely, even if imported keys have since changed or vanished.
  Future<void> importLegacyOnce({
    required String ownerRegistrationId,
    required String sourceDigest,
    required Future<List<CypherKeyEntity>> Function() readKeys,
  }) async {
    if (ownerRegistrationId.isEmpty || !RegExp(r'^[0-9a-f]{64}$').hasMatch(sourceDigest)) {
      throw const LegacySignalImportException(LegacySignalImportFailure.invalidSource);
    }
    final int watchId = SignalKeyActivityWatch.note('importLegacyOnce', mutating: true);
    try {
      await _db.writeLock((SqliteWriteContext writer) async {
        // FULL guarantees a durable commit in WAL mode. Refuse an unexpected
        // journal mode rather than delete the only durable source snapshot.
        if ((await writer.get('PRAGMA journal_mode')).columnAt(0) != 'wal') {
          throw const LegacySignalImportException(LegacySignalImportFailure.storage);
        }
        final int previous = (await writer.get('PRAGMA synchronous')).columnAt(0) as int;
        final String restore = switch (previous) {
          0 => 'PRAGMA synchronous = OFF',
          1 => 'PRAGMA synchronous = NORMAL',
          2 => 'PRAGMA synchronous = FULL',
          3 => 'PRAGMA synchronous = EXTRA',
          _ => throw const LegacySignalImportException(LegacySignalImportFailure.storage),
        };
        // The destination must be durable before deleting the source in a
        // different database. Scope FULL to this writer/import, not live ciphers.
        await writer.execute('PRAGMA synchronous = FULL');
        try {
          await writer.writeTransaction((SqliteWriteContext tx) async {
            final Row? receipt = await tx.getOptional('SELECT owner, source_digest FROM SignalKeyMigration WHERE name = ?', <Object?>[
              'legacy-crc32-v1',
            ]);
            if (receipt != null) {
              if (receipt['owner'] != ownerRegistrationId || receipt['source_digest'] != sourceDigest) {
                throw const LegacySignalImportException(LegacySignalImportFailure.sourceChanged);
              }
              return;
            }
            if (await tx.getOptional('SELECT 1 FROM CypherKey LIMIT 1') != null) {
              throw const LegacySignalImportException(LegacySignalImportFailure.destinationInUse);
            }
            final List<CypherKeyEntity> keys = await readKeys();
            final List<List<Object?>> parameters = <List<Object?>>[];
            for (final CypherKeyEntity key in keys) {
              if (key.id.isEmpty || key.key.isEmpty || !_legacyImportTypes.contains(key.type)) {
                throw const LegacySignalImportException(LegacySignalImportFailure.invalidSource);
              }
              parameters.add(<Object?>[key.id, key.type.value, key.key]);
            }
            await tx.executeBatch('INSERT INTO CypherKey (id, type, key) VALUES (?, ?, ?)', parameters);
            await tx.execute('INSERT INTO SignalKeyMigration (name, owner, source_digest) VALUES (?, ?, ?)', <Object?>[
              'legacy-crc32-v1',
              ownerRegistrationId,
              sourceDigest,
            ]);
          });
        } finally {
          await writer.execute(restore);
        }
      });
    } on LegacySignalImportException {
      rethrow;
    } catch (_) {
      // SQL errors can retain bound key bytes. Keep only the recovery category.
      throw const LegacySignalImportException(LegacySignalImportFailure.storage);
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  Future<ResultSet> selectByIdAndType(String id, CypherKeyType type) async {
    final int watchId = SignalKeyActivityWatch.note('selectByIdAndType', mutating: false);
    try {
      return await _redactSql(() => _access.getAll('SELECT * FROM $_table WHERE $_colId = ? AND $_colType = ?', <Object?>[id, type.value]));
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  Future<ResultSet> selectByType(CypherKeyType type) async {
    final int watchId = SignalKeyActivityWatch.note('selectByType', mutating: false);
    try {
      return await _redactSql(() => _access.getAll('SELECT * FROM $_table WHERE $_colType = ?', <Object?>[type.value]));
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  Future<void> deleteByIdAndType(String id, CypherKeyType type) async {
    final int watchId = SignalKeyActivityWatch.note('deleteByIdAndType', mutating: true);
    try {
      await _redactSql(() => _access.execute('DELETE FROM $_table WHERE $_colId = ? AND $_colType = ?', <Object?>[id, type.value]));
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  Future<void> deleteById(String id) async {
    final int watchId = SignalKeyActivityWatch.note('deleteById', mutating: true);
    try {
      await _redactSql(() => _access.execute('DELETE FROM $_table WHERE $_colId = ?', <Object?>[id]));
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  /// Removes ALL rows from the CypherKey table. The schema is preserved.
  ///
  /// Used by app-level data wipe flows (account reset / self-destruct)
  /// to drop every stored Signal Protocol key (identity, sessions,
  /// pre-keys, signed pre-keys) in a single statement.
  Future<void> deleteAll() async {
    final int watchId = SignalKeyActivityWatch.note('deleteAll', mutating: true);
    try {
      await _redactSql(() => _access.execute('DELETE FROM $_table'));
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  /// Returns the highest stored pre-key ID (cast to INTEGER for numeric
  /// comparison), or NULL if none exist.
  Future<Row> selectLastPreKeyId() async {
    final int watchId = SignalKeyActivityWatch.note('selectLastPreKeyId', mutating: false);
    try {
      return await _redactSql(
        () => _access.get('SELECT MAX(CAST($_colId AS INTEGER)) as $_colId FROM $_table WHERE $_colType = ?', <Object?>[
          CypherKeyType.preKey.value,
        ]),
      );
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  /// Highest numeric id among rows of [types], or null when there are none.
  Future<int?> selectMaxNumericId(List<CypherKeyType> types) async {
    final int watchId = SignalKeyActivityWatch.note('selectMaxNumericId', mutating: false);
    try {
      final String marks = List<String>.filled(types.length, '?').join(', ');
      final Row row = await _redactSql(
        () => _access.get('SELECT MAX(CAST($_colId AS INTEGER)) AS $_colId FROM $_table WHERE $_colType IN ($marks)', <Object?>[
          for (final CypherKeyType type in types) type.value,
        ]),
      );
      return row[_colId] as int?;
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  /// Number of rows of [type].
  Future<int> countByType(CypherKeyType type) async {
    final int watchId = SignalKeyActivityWatch.note('countByType', mutating: false);
    try {
      final Row row = await _redactSql(
        () => _access.get('SELECT COUNT(*) AS count FROM $_table WHERE $_colType = ?', <Object?>[type.value]),
      );
      return (row['count'] as int?) ?? 0;
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  /// Inserts [entity] unless a row with its id and type exists.
  Future<void> insertIfAbsent(CypherKeyEntity entity) async {
    final int watchId = SignalKeyActivityWatch.note('insertIfAbsent', mutating: true);
    try {
      await _redactSql(
        () => _access.execute('INSERT OR IGNORE INTO $_table ($_colId, $_colType, $_colKey) VALUES (?, ?, ?)', <Object?>[
          entity.id,
          entity.type.value,
          entity.key,
        ]),
      );
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }

  /// Returns the number of stored one-time pre-keys (unconsumed OPKs).
  Future<int> countPreKeys() async {
    final int watchId = SignalKeyActivityWatch.note('countPreKeys', mutating: false);
    try {
      final Row row = await _redactSql(
        () => _access.get('SELECT COUNT(*) AS count FROM $_table WHERE $_colType = ?', <Object?>[CypherKeyType.preKey.value]),
      );
      return (row['count'] as int?) ?? 0;
    } finally {
      SignalKeyActivityWatch.done(watchId);
    }
  }
}

class _ProtocolTransaction {
  final SqliteWriteContext context;
  bool active = true;
  _ProtocolTransaction(this.context);
}

// Sanitize at the DAO boundary, before protocol logs or callers see SQLite's
// SQL text, bound key material, or trigger messages. Retain numeric diagnostics.
Future<T> _redactSql<T>(Future<T> Function() action) async {
  try {
    return await action();
  } on SqliteException catch (error) {
    throw SqliteException(error.extendedResultCode, 'Signal key storage operation failed');
  }
}
