import 'dart:async';
import 'dart:io';

import 'package:sqlite3/sqlite3.dart';

import 'signal_key_cipher.dart';
import 'signal_key_file_ops.dart';
import 'signal_key_store_files.dart';
import 'signal_key_store_paths.dart';

/// Takes the host's account lease. Returns its release callback, or `null`
/// when the lease is held elsewhere.
typedef SignalStoreLease = Future<Future<void> Function()?> Function();

/// Outcomes of `SignalStoreMigrator.migrate` that are not errors.
enum SignalStoreMigrationResult {
  /// The plaintext store was converted and the base file retired.
  converted,

  /// The store was already encrypted and opens with this key; the base file is
  /// retired now if it was not before.
  alreadyEncrypted,

  /// There is no store to convert.
  noStore,

  /// The lease was not available. Nothing was touched.
  leaseUnavailable,

  /// The budget ran out or the host cancelled before the commit point. The
  /// plaintext store is as before.
  outOfTime,
}

/// Points of a conversion at which a test can stop the process.
enum SignalStoreMigrationStep { started, writersHeld, exported, verified, fenced, checkpointed, renamed, reopened, retired }

/// Schema version of `signal_keys.db` this code converts. A store at any other
/// version may still be written by an opener's own schema migration, which the
/// fence does not stop.
const int _convertibleSchemaVersion = 1;

const String _fencePrefix = 'arx_signal_store_fence_';

/// One-way encryption of a plaintext Signal key store into `<stem>.enc.db`.
///
/// Writers need not be stopped. From the commit of the fence, a connection to
/// the old file gets an error on every row write, so no write can be accepted
/// and then lost. The host's lease only avoids those errors.
abstract final class SignalStoreMigrator {
  static final Map<String, Future<void>> _queues = <String, Future<void>>{};

  /// Converts the store at [basePath], or finishes an interrupted conversion.
  /// Once an encrypted file exists, call it at every foreground start until
  /// `SignalKeyStorePaths.isBaseRetired`, also with the rollout off.
  ///
  /// [budget] and [isCancelled] are checked before the fence is committed; after
  /// that the conversion runs to its end. The work is synchronous SQLite on the
  /// calling isolate: call from a background isolate.
  ///
  /// The process must be able to create the store's directory entries; the
  /// encrypted file is written beside the plaintext one.
  ///
  /// Throws [SignalKeyStoreException]. Nothing is lost whatever the failure.
  /// When it throws after the rename, the store is already encrypted and a
  /// later call retires the base file.
  static Future<SignalStoreMigrationResult> migrate(
    String basePath,
    SignalKeyCipher cipher, {
    required SignalStoreLease acquireLease,
    Duration budget = const Duration(seconds: 10),
    bool Function()? isCancelled,
    void Function(SignalStoreMigrationStep step)? onStep,
  }) {
    final SignalKeyStorePaths paths = SignalKeyStorePaths(basePath);
    final Stopwatch spent = Stopwatch();
    return _exclusively(paths, acquireLease, SignalStoreMigrationResult.leaseUnavailable, () {
      spent.start();
      checkCipherAvailable(cipher);
      switch (paths.kind) {
        case SignalKeyStoreKind.missing:
          return SignalStoreMigrationResult.noStore;
        case SignalKeyStoreKind.encrypted:
        case SignalKeyStoreKind.plaintext:
          return _withConversionLock(paths, () {
            // Another conversion may have finished before the lock was taken.
            if (paths.kind == SignalKeyStoreKind.encrypted) {
              _finish(paths, cipher, onStep);
              return SignalStoreMigrationResult.alreadyEncrypted;
            }
            return _convert(paths, cipher, () => spent.elapsed > budget || (isCancelled?.call() ?? false), onStep);
          });
      }
    });
  }

  /// Removes the fence a killed conversion left on the plaintext store, so that
  /// it accepts writes again. Run it at every foreground start, before the
  /// store is opened, whether or not a conversion will follow. No other opener
  /// may do this.
  ///
  /// Returns whether a fence was removed. Never touches a store that has an
  /// encrypted file, and returns false without the lease.
  static Future<bool> clearStaleFence(String basePath, {required SignalStoreLease acquireLease}) {
    final SignalKeyStorePaths paths = SignalKeyStorePaths(basePath);
    return _exclusively(paths, acquireLease, false, () {
      if (paths.kind != SignalKeyStoreKind.plaintext) {
        return false;
      }
      return _withConversionLock(paths, () {
        final bool removed = _removeFence(paths);
        if (!storeFileExists(paths.encryptedPath)) {
          deleteStoreFile(paths.temporaryPath);
        }
        return removed;
      });
    });
  }

  /// One call at a time per store on this isolate, under the host's lease.
  static Future<T> _exclusively<T>(SignalKeyStorePaths paths, SignalStoreLease acquireLease, T withoutLease, T Function() body) async {
    final Future<void> previous = _queues[paths.basePath] ?? Future<void>.value();
    final Completer<void> done = Completer<void>();
    _queues[paths.basePath] = done.future;
    try {
      await previous;
      final Future<void> Function()? release = await acquireLease();
      if (release == null) {
        return withoutLease;
      }
      try {
        return body();
      } on SqliteException catch (e) {
        // SqliteException prints the statement and its parameters (the key).
        throw SignalKeyStoreException(
          _isBusy(e) ? SignalKeyStoreFailure.inUse : SignalKeyStoreFailure.conversionFailed,
          sqliteCode: e.extendedResultCode,
        );
      } on FileSystemException {
        throw const SignalKeyStoreException(SignalKeyStoreFailure.conversionFailed);
      } finally {
        await release();
      }
    } finally {
      done.complete();
    }
  }

  /// Excludes conversions in other processes and isolates, which a desktop host
  /// has no lease for.
  static T _withConversionLock<T>(SignalKeyStorePaths paths, T Function() body) {
    final Database lock = sqlite3.open(paths.conversionLockPath);
    try {
      lock.execute('PRAGMA busy_timeout = 0');
      lock.execute('BEGIN EXCLUSIVE');
      return body();
    } finally {
      lock.dispose();
    }
  }

  static SignalStoreMigrationResult _convert(
    SignalKeyStorePaths paths,
    SignalKeyCipher cipher,
    bool Function() outOfTime,
    void Function(SignalStoreMigrationStep step)? onStep,
  ) {
    void reached(SignalStoreMigrationStep step) => onStep?.call(step);
    reached(SignalStoreMigrationStep.started);
    checkPlaintextStore(paths);
    _removeFence(paths);
    final String temporary = paths.temporaryPath;
    _deleteTemporary(paths);

    final Database writerLock = sqlite3.open(paths.basePath, mode: OpenMode.readWrite);
    bool fenced = false;
    bool renamed = false;
    try {
      writerLock.execute('PRAGMA busy_timeout = 5000');
      writerLock.execute('PRAGMA synchronous = FULL');
      writerLock.execute('PRAGMA fullfsync = ON');
      if (writerLock.select('PRAGMA user_version').first.columnAt(0) != _convertibleSchemaVersion) {
        throw const SignalKeyStoreException(SignalKeyStoreFailure.unsupportedSchema);
      }
      writerLock.execute('BEGIN IMMEDIATE');
      reached(SignalStoreMigrationStep.writersHeld);
      if (!_passesIntegrityCheck(writerLock)) {
        throw const SignalKeyStoreException(SignalKeyStoreFailure.sourceDamaged);
      }
      _export(paths, cipher);
      reached(SignalStoreMigrationStep.exported);
      _verifyExport(temporary, cipher);
      reached(SignalStoreMigrationStep.verified);
      if (outOfTime()) {
        writerLock.execute('ROLLBACK');
        _deleteTemporary(paths);
        return SignalStoreMigrationResult.outOfTime;
      }
      _installFence(writerLock);
      writerLock.execute('COMMIT');
      fenced = true;
      reached(SignalStoreMigrationStep.fenced);
      // The fence has to be in the main file: a late reader of the old file
      // does not see this WAL.
      if (writerLock.select('PRAGMA wal_checkpoint(TRUNCATE)').first.columnAt(0) != 0) {
        throw const SignalKeyStoreException(SignalKeyStoreFailure.inUse);
      }
      reached(SignalStoreMigrationStep.checkpointed);
      // The commit point.
      if (!renameExclusively(temporary, paths.encryptedPath)) {
        throw const SignalKeyStoreException(SignalKeyStoreFailure.conversionFailed);
      }
      renamed = true;
      syncParentDirectory(paths.encryptedPath);
      reached(SignalStoreMigrationStep.renamed);
    } finally {
      writerLock.dispose();
      if (!renamed) {
        // Best effort: the next start clears what is left.
        try {
          if (fenced) {
            _removeFence(paths);
          }
          _deleteTemporary(paths);
        } on Exception {
          // The original failure is the one to report.
        }
      }
    }
    _finish(paths, cipher, onStep);
    return SignalStoreMigrationResult.converted;
  }

  /// Opens the encrypted file and only then retires the base file.
  static void _finish(SignalKeyStorePaths paths, SignalKeyCipher cipher, void Function(SignalStoreMigrationStep step)? onStep) {
    checkEncryptedStore(paths, cipher);
    onStep?.call(SignalStoreMigrationStep.reopened);
    retireBaseStore(paths);
    _deleteTemporary(paths);
    onStep?.call(SignalStoreMigrationStep.retired);
  }

  static void _export(SignalKeyStorePaths paths, SignalKeyCipher cipher) {
    // A second connection: it sees the committed state, which the writer lock
    // of the first one freezes. Opened with CREATE because ATTACH inherits the
    // flag and has to create the temporary file; the base file exists.
    final Database db = sqlite3.open(paths.basePath);
    try {
      db.execute('PRAGMA fullfsync = ON');
      db.execute('ATTACH DATABASE ? AS encrypted KEY ?', <Object?>[paths.temporaryPath, cipher.sqlCipherRawKey]);
      for (final String statement in SignalKeyCipher.settingStatements('encrypted.')) {
        db.execute(statement);
      }
      db.execute('PRAGMA encrypted.synchronous = FULL');
      db.select("SELECT sqlcipher_export('encrypted')");
      for (final String pragma in const <String>['user_version', 'application_id']) {
        final int value = db.select('PRAGMA main.$pragma').first.columnAt(0) as int;
        db.execute('PRAGMA encrypted.$pragma = $value');
      }
      _requireSameContent(db);
      db.execute('DETACH DATABASE encrypted');
    } finally {
      db.dispose();
    }
  }

  /// Opens the export as the app will, and leaves it in WAL mode with no WAL.
  static void _verifyExport(String temporary, SignalKeyCipher cipher) {
    final Database db = sqlite3.open(temporary, mode: OpenMode.readWrite);
    try {
      applySignalKeyCipher(db, cipher);
      if (db.select('PRAGMA cipher_integrity_check').isNotEmpty || !_passesIntegrityCheck(db)) {
        throw const SignalKeyStoreException(SignalKeyStoreFailure.conversionFailed);
      }
      db.execute('PRAGMA fullfsync = ON');
      db.execute('PRAGMA synchronous = FULL');
      db.select('PRAGMA journal_mode = WAL');
    } finally {
      db.dispose();
    }
    if (storeFileLength('$temporary-wal') > 0 || storeFileExists('$temporary-journal')) {
      throw const SignalKeyStoreException(SignalKeyStoreFailure.conversionFailed);
    }
    deleteStoreFile('$temporary-wal');
    deleteStoreFile('$temporary-shm');
  }

  static void _installFence(Database db) {
    final ResultSet tables = db.select("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'");
    for (int i = 0; i < tables.length; i++) {
      final String table = _quote(tables[i].columnAt(0) as String);
      for (final String operation in const <String>['INSERT', 'UPDATE', 'DELETE']) {
        db.execute(
          'CREATE TRIGGER $_fencePrefix${operation}_$i BEFORE $operation ON $table '
          "BEGIN SELECT RAISE(ABORT, 'signal_store_migrating'); END",
        );
      }
    }
  }

  /// Under the write lock, and only while no encrypted file exists: once it
  /// does, the base file is dead and stays fenced.
  static bool _removeFence(SignalKeyStorePaths paths) {
    if (!storeFileHasBytes(paths.basePath) || storeFileLength(paths.basePath) % 512 != 0) {
      return false;
    }
    final Database db = sqlite3.open(paths.basePath, mode: OpenMode.readWrite);
    try {
      db.execute('PRAGMA busy_timeout = 5000');
      db.execute('PRAGMA synchronous = FULL');
      db.execute('PRAGMA fullfsync = ON');
      db.execute('BEGIN IMMEDIATE');
      if (storeFileExists(paths.encryptedPath)) {
        db.execute('ROLLBACK');
        return false;
      }
      final ResultSet triggers = db.select(
        "SELECT name FROM sqlite_master WHERE type = 'trigger' AND substr(name, 1, ${_fencePrefix.length}) = '$_fencePrefix'",
      );
      for (final Row trigger in triggers) {
        db.execute('DROP TRIGGER ${_quote(trigger.columnAt(0) as String)}');
      }
      db.execute('COMMIT');
      return triggers.isNotEmpty;
    } finally {
      db.dispose();
    }
  }

  static void _deleteTemporary(SignalKeyStorePaths paths) {
    for (final String suffix in const <String>['', '-journal', '-wal', '-shm']) {
      deleteStoreFile('${paths.temporaryPath}$suffix');
    }
  }

  static bool _passesIntegrityCheck(Database db) {
    final ResultSet rows = db.select('PRAGMA main.integrity_check');
    return rows.length == 1 && rows.first.columnAt(0) == 'ok';
  }

  /// Compares the schema and, per table, every row with its multiplicity.
  static void _requireSameContent(Database db) {
    List<String> rows(String sql) => <String>[for (final Row row in db.select(sql)) row.values.toString()];
    String schema(String name) =>
        'SELECT type, name, tbl_name, sql FROM $name.sqlite_master '
        "WHERE name NOT LIKE 'sqlite_stat%' ORDER BY type, name";
    bool same = rows(schema('main')).join('\n') == rows(schema('encrypted')).join('\n');
    final ResultSet tables = db.select("SELECT name FROM main.sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_stat%'");
    for (final Row table in tables) {
      if (!same) {
        break;
      }
      final String name = _quote(table.columnAt(0) as String);
      final String values = <String>[
        for (final Row column in db.select('PRAGMA main.table_info($name)')) _comparable(_quote(column['name'] as String)),
      ].join(', ');
      String content(String schemaName) => 'SELECT $values, count(*) FROM $schemaName.$name GROUP BY $values';
      for (final (String left, String right) in const <(String, String)>[('main', 'encrypted'), ('encrypted', 'main')]) {
        same = same && db.select('SELECT * FROM (${content(left)}) EXCEPT SELECT * FROM (${content(right)}) LIMIT 1').isEmpty;
      }
    }
    if (!same) {
      throw const SignalKeyStoreException(SignalKeyStoreFailure.conversionFailed);
    }
  }

  static String _comparable(String column) =>
      "typeof($column) || ':' || CASE typeof($column) WHEN 'real' THEN quote($column) ELSE hex($column) END";

  static String _quote(String identifier) => '"${identifier.replaceAll('"', '""')}"';

  static bool _isBusy(SqliteException e) => e.resultCode == 5 || e.resultCode == 6;
}
