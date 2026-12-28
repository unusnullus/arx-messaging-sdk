import 'dart:async';

import 'package:pipe_log/pipe_log.dart';
import 'package:signal_crypto/src/persistence/sqlite_identity_change_store.dart';
import 'package:sqlite3/common.dart';
import 'package:sqlite_async/sqlite_async.dart';

import 'cypher_key_dao.dart';
import 'signal_key_cipher.dart';
import 'signal_key_open_factory.dart';
import 'signal_key_store_files.dart' if (dart.library.js_interop) 'signal_key_store_files_web.dart';
import 'signal_key_store_paths.dart';
import 'sqlite_reader_pool_drain.dart';

const String _createTableSql = '''
CREATE TABLE IF NOT EXISTS CypherKey (
  id    TEXT NOT NULL,
  type  TEXT NOT NULL,
  key   BLOB NOT NULL,
  PRIMARY KEY (id, type)
)
''';

/// Outcome of [SignalKeyDatabase.quiesceForSuspend] / [quiesceAllForSuspend].
class KeyDbSuspendOutcome {
  /// `true` when the reader pool was empty at the drain instant.
  final bool drained;

  /// Wall time spent waiting for reader locks.
  final int drainMs;

  /// `true` when `PRAGMA wal_checkpoint(PASSIVE)` completed without throw.
  final bool checkpointed;

  const KeyDbSuspendOutcome({required this.drained, required this.drainMs, required this.checkpointed});

  static const KeyDbSuspendOutcome empty = KeyDbSuspendOutcome(drained: true, drainMs: 0, checkpointed: true);
}

/// PRD-283 §12 — reader-pool size for `signal_keys.db`.
///
/// `sqlite_async` defaults to `SqliteDatabase.defaultMaxReaders = 5`, so this
/// pool used to ramp to 5 readers + 1 writer = **6** connections, each holding
/// a shared DMS lock on byte 0 of `signal_keys.db-shm` for its whole life.
///
/// The app and key databases have independent reader pools. Both can open
/// at startup, so limiting the app pool alone leaves the key database with
/// its default lock count during iOS suspension (`0xdead10cc`).
///
/// Readers queue rather than fail when the pool is saturated, so lowering this
/// costs latency under heavy parallel reads, never correctness. Revert is this
/// one constant.
const int kSignalKeyDbMaxReaders = 2;

/// Self-contained SQLite database for Signal Protocol key storage.
///
/// Opens (or creates) a dedicated DB file at [path] and runs the schema
/// migration automatically. Use [dao] to interact with the CypherKey table.
///
/// Live instances are tracked so a pause / background-isolate teardown can
/// quiesce every open handle — including the FCM lightweight messenger, which
/// never registers a SecureMessenger facade.
class SignalKeyDatabase {
  static final Set<SignalKeyDatabase> _live = <SignalKeyDatabase>{};

  /// Drain budget for the key-store pool. Queries here are single-row PK
  /// lookups; the pause path already spends time on comm_pipe drain + two
  /// checkpoints.
  static const Duration drainTimeout = Duration(milliseconds: 300);

  /// AM-5305 — how long a pause waits for the writer of one store. The host has a few seconds for all of it, two of them for the
  /// comm_pipe drain.
  static const Duration writerTimeout = Duration(milliseconds: 500);

  final SqliteDatabase _database;
  final LogFn? _onLog;
  late final CypherKeyDao dao;
  late final SqliteIdentityChangeStore identityChanges;

  SignalKeyDatabase._(this._database, {LogFn? onLog}) : _onLog = onLog;

  /// Opens the database at [path] and ensures the schema exists.
  ///
  /// Pass an empty string or `:memory:` for an in-memory database (useful in
  /// tests).
  ///
  /// [onLog] — optional; logs open/migrate/close (no key material).
  ///
  /// [encryptionKey] — AM-1809: SQLCipher passphrase, see
  /// [SignalKeyOpenFactory.encryptionKey]. `null` keeps the plain database.
  ///
  /// [cipher] — AM-5081: SQLCipher raw key and salt for the encrypted form of
  /// the store. [path] stays the base name (`<stem>.db`); which file is opened
  /// follows [SignalKeyStorePaths.kind]: the encrypted file when it exists
  /// (keyed), else the base file (without a key: it is not converted yet, see
  /// `SignalStoreMigrator`).
  ///
  /// [createIfMissing] — whether a store that does not exist may be created.
  /// Defaults to true without a [cipher], as before, and to false with one.
  /// Creating with a [cipher] makes the encrypted file and retires the base
  /// name.
  ///
  /// Throws [SignalKeyStoreException] when the files, the key and the loaded
  /// library do not fit. No existing file is changed by such a failure.
  static Future<SignalKeyDatabase> open(
    String path, {
    LogFn? onLog,
    bool readOnly = false,
    String? encryptionKey,
    SignalKeyCipher? cipher,
    bool? createIfMissing,
  }) async {
    if (encryptionKey != null && cipher != null) {
      throw ArgumentError('Give encryptionKey or cipher, not both');
    }
    final bool inMemory = path.isEmpty || path == ':memory:';
    if (inMemory && cipher != null) {
      throw ArgumentError('A cipher needs a database file');
    }
    final bool create = !readOnly && (createIfMissing ?? cipher == null);
    final SignalKeyOpenFactory factory;
    bool retireBase = false;
    if (inMemory || encryptionKey != null) {
      factory = SignalKeyOpenFactory(path: path, encryptionKey: encryptionKey, createIfMissing: createIfMissing ?? true);
    } else {
      final SignalKeyStorePaths paths = SignalKeyStorePaths(path);
      if (cipher != null) {
        checkCipherAvailable(cipher);
      }
      final SignalKeyStoreKind kind = paths.kind;
      switch (kind) {
        case SignalKeyStoreKind.encrypted:
          if (cipher == null) {
            throw const SignalKeyStoreException(SignalKeyStoreFailure.encryptedWithoutKey);
          }
          checkEncryptedStore(paths, cipher);
          factory = SignalKeyOpenFactory(path: paths.encryptedPath, cipher: cipher, createIfMissing: false);
        case SignalKeyStoreKind.plaintext:
          try {
            checkPlaintextStore(paths);
          } on SignalKeyStoreException {
            // Converted since [kind] was read.
            if (paths.kind != SignalKeyStoreKind.encrypted) {
              rethrow;
            }
            return open(path, onLog: onLog, readOnly: readOnly, cipher: cipher, createIfMissing: createIfMissing);
          }
          factory = SignalKeyOpenFactory(path: paths.basePath, createIfMissing: false);
        case SignalKeyStoreKind.missing:
          if (!create) {
            throw const SignalKeyStoreException(SignalKeyStoreFailure.storeMissing);
          }
          factory = SignalKeyOpenFactory(path: cipher == null ? paths.basePath : paths.encryptedPath, cipher: cipher);
          retireBase = cipher != null;
      }
    }
    factory.verifyKey(readOnly: readOnly);
    final SqliteDatabase database = SqliteDatabase.withFactory(factory, maxReaders: kSignalKeyDbMaxReaders);
    final SignalKeyDatabase instance = SignalKeyDatabase._(database, onLog: onLog);
    onLog?.call(LogLevel.debug, 'SignalKeyDatabase.open readOnly=$readOnly encrypted=${instance.isEncrypted}');
    if (!readOnly) {
      try {
        await instance._migrate();
        if (retireBase) {
          retireBaseStore(SignalKeyStorePaths(path));
        }
      } catch (_) {
        await database.close();
        rethrow;
      }
    }
    instance.dao = CypherKeyDao(database);
    instance.identityChanges = SqliteIdentityChangeStore(database);
    if (!readOnly) {
      onLog?.call(LogLevel.info, 'SignalKeyDatabase schema ready');
    }
    instance._register();
    return instance;
  }

  /// Creates a [SignalKeyDatabase] from an existing [SqliteConnection].
  ///
  /// The caller is responsible for running the migration. This is useful for
  /// tests with in-memory databases.
  static Future<SignalKeyDatabase> fromConnection(SqliteDatabase database, {LogFn? onLog}) async {
    final SignalKeyDatabase instance = SignalKeyDatabase._(database, onLog: onLog);
    await instance._migrate();
    instance.dao = CypherKeyDao(database);
    instance.identityChanges = SqliteIdentityChangeStore(database);
    onLog?.call(LogLevel.info, 'SignalKeyDatabase.fromConnection migrated');
    instance._register();
    return instance;
  }

  Future<void> _migrate() async {
    // Version 0 is the existing unversioned CypherKey-only database. The
    // receipt is intentionally outside CypherKey: a key reset must not make
    // a committed import replayable. Removing the account file removes both.
    // Use the writer connection even for the version probe: the read-only
    // reader pool cannot open a file that does not exist on a fresh install.
    await _database.writeLock((SqliteWriteContext writer) async {
      final int current = (await writer.get('PRAGMA user_version')).columnAt(0) as int;
      if (current == 1) {
        return;
      }
      await writer.writeTransaction((SqliteWriteContext tx) async {
        final int version = (await tx.get('PRAGMA user_version')).columnAt(0) as int;
        if (version < 0 || version > 1) {
          throw StateError('Unsupported Signal key database schema');
        }
        if (version < 1) {
          await tx.execute(_createTableSql);
          await tx.execute('''
CREATE TABLE SignalKeyMigration (
  name TEXT NOT NULL PRIMARY KEY,
  owner TEXT NOT NULL,
  source_digest TEXT NOT NULL
)
''');
          await tx.execute('PRAGMA user_version = 1');
        }
      });
    });
  }

  /// The underlying connection, exposed for advanced use cases.
  SqliteConnection get connection => _database;

  /// Whether this handle is keyed.
  bool get isEncrypted {
    final SignalKeyOpenFactory? factory = switch (_database.openFactory) {
      final SignalKeyOpenFactory factory => factory,
      _ => null,
    };
    return factory?.cipher != null || factory?.encryptionKey != null;
  }

  /// The file this handle was opened against (empty / `:memory:` for the
  /// in-memory test databases). AM-1859 — the key that lets a caller close the
  /// handles belonging to one account without holding a reference to them.
  String get path => _database.openFactory.path;

  /// Live-handle count. A lightweight messenger that never [close]s stays
  /// here until the isolate dies — [quiesceAllForSuspend] still covers it.
  static int get liveInstanceCount => _live.length;

  /// AM-1859 — closes every live handle opened against [path]; returns how many.
  ///
  /// This exists because nothing else could. The main stack opens its keystore
  /// inside `SecureMessengerDI.setUp` and lets the [SignalKeyDatabase] go out of
  /// scope — only its `dao` escapes — so no caller has a reference to close, and
  /// `unregisterAll` is synchronous and cannot await one anyway. The handle then
  /// lives in [_live] until the isolate dies. Two consequences that made this a
  /// bug rather than untidiness:
  ///
  ///  * every later suspend PASSIVE-checkpoints every **departed** account's
  ///    keystore too ([quiesceAllForSuspend] walks [_live]), which is extra App
  ///    Group I/O inside the exact window the `0xdead10cc` mitigation exists to
  ///    shrink;
  ///  * account removal unlinks the file while a connection still holds it.
  ///
  /// Matching by path is deliberate: it scopes the close to one account's file
  /// without the caller having to track instances. Note the registry is **per
  /// isolate** — the background FCM isolate has its own [_live], so a
  /// foreground call here cannot reach a handle opened there.
  ///
  /// Best-effort per handle — a close that throws is logged by [close] and the
  /// handle is still dropped from [_live], so one stuck connection cannot block
  /// the rest.
  static Future<int> closeForPath(String path) async {
    if (path.isEmpty) {
      return 0;
    }
    final List<SignalKeyDatabase> matches = <SignalKeyDatabase>[
      for (final SignalKeyDatabase db in _live)
        if (SignalKeyStorePaths(db.path).basePath == SignalKeyStorePaths(path).basePath) db,
    ];
    int closed = 0;
    for (final SignalKeyDatabase db in matches) {
      try {
        await db.close();
        closed++;
      } catch (_) {
        // `close()` already unregistered it; a throw here must not strand the
        // remaining handles.
      }
    }
    return closed;
  }

  void _register() {
    _live.add(this);
  }

  void _unregister() {
    _live.remove(this);
  }

  /// Toggles SQLite's commit-hook auto-checkpoint on this connection.
  ///
  /// `true` restores the SQLite default (1000 pages, ~4 MiB). `false` disables
  /// it so a `COMMIT` cannot `pwrite` the WAL at suspend (crash 8 class).
  Future<void> configureAutoReclaim({required bool enabled}) async {
    final int pages = enabled ? SignalKeyOpenFactory.foregroundAutoCheckpointPages : 0;
    await _database.execute('PRAGMA wal_autocheckpoint = $pages');
  }

  /// Disables auto-reclaim, drains the reader pool, then PASSIVE-checkpoints.
  ///
  /// AM-5305 — not while the writer stays busy for longer than [writerTimeout]. What is left out then does not come later either,
  /// when the host is back; the next pause does it.
  Future<KeyDbSuspendOutcome> quiesceForSuspend() async {
    try {
      await _writeInTime('PRAGMA wal_autocheckpoint = 0');
    } on TimeoutException {
      return const KeyDbSuspendOutcome(drained: false, drainMs: 0, checkpointed: false);
    }
    final ReaderPoolDrainOutcome drain = await drainSqliteReaderPool(
      maxReaders: _database.maxReaders,
      withReadLock: (Future<void> Function() body) => _database.readLock((_) => body()),
      timeout: drainTimeout,
    );
    bool checkpointed = false;
    try {
      await _writeInTime('PRAGMA wal_checkpoint(PASSIVE)');
      checkpointed = true;
    } catch (_) {
      // Best-effort — must not block lifecycle.
    }
    return KeyDbSuspendOutcome(drained: drain.drained, drainMs: drain.elapsedMs, checkpointed: checkpointed);
  }

  Future<void> _writeInTime(String sql) =>
      _database.writeLock((SqliteWriteContext writer) => writer.execute(sql), lockTimeout: writerTimeout);

  /// Re-enables auto-reclaim after a [quiesceForSuspend] cycle.
  Future<void> resumeFromSuspend() => configureAutoReclaim(enabled: true);

  /// Quiesces every live handle. Empty registry is a successful no-op.
  static Future<KeyDbSuspendOutcome> quiesceAllForSuspend() async {
    final List<SignalKeyDatabase> snapshot = List<SignalKeyDatabase>.of(_live);
    if (snapshot.isEmpty) {
      return KeyDbSuspendOutcome.empty;
    }
    bool drained = true;
    bool checkpointed = true;
    int drainMs = 0;
    for (final SignalKeyDatabase db in snapshot) {
      final KeyDbSuspendOutcome outcome = await db.quiesceForSuspend();
      drained = drained && outcome.drained;
      checkpointed = checkpointed && outcome.checkpointed;
      drainMs += outcome.drainMs;
    }
    return KeyDbSuspendOutcome(drained: drained, drainMs: drainMs, checkpointed: checkpointed);
  }

  /// Re-enables auto-reclaim on every live handle.
  static Future<void> resumeAllFromSuspend() async {
    final List<SignalKeyDatabase> snapshot = List<SignalKeyDatabase>.of(_live);
    for (final SignalKeyDatabase db in snapshot) {
      await db.resumeFromSuspend();
    }
  }

  /// Writer-connection read of `wal_autocheckpoint` (per-connection pragma).
  ///
  /// `getAll` would hit a reader isolate that still has the factory default of
  /// 0; auto-reclaim is toggled on the writer, which is the connection that
  /// runs `COMMIT`.
  Future<int> debugReadWalAutocheckpoint() async {
    return _database.writeTransaction((SqliteWriteContext tx) async {
      final ResultSet rows = await tx.getAll('PRAGMA wal_autocheckpoint');
      return rows.first.columnAt(0) as int;
    });
  }

  /// Writer-connection read of `busy_timeout`.
  Future<int> debugReadBusyTimeout() async {
    return _database.writeTransaction((SqliteWriteContext tx) async {
      final ResultSet rows = await tx.getAll('PRAGMA busy_timeout');
      return rows.first.columnAt(0) as int;
    });
  }

  Future<void> close() async {
    // Unregister FIRST so a throwing/hanging close cannot leave a dead handle in
    // [_live] for [quiesceAllForSuspend] to walk on every later suspend.
    _unregister();
    _onLog?.call(LogLevel.info, 'SignalKeyDatabase.close');
    await _database.close();
  }
}
