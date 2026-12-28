import 'package:sqlite_async/sqlite3.dart' as sqlite;
import 'package:sqlite_async/sqlite3_common.dart';
import 'package:sqlite_async/sqlite_async.dart';

import 'signal_key_cipher.dart';
import 'sqlcipher_key.dart';

/// sqlite_async open factory for `signal_keys.db`.
///
/// Listed after [DefaultSqliteOpenFactory.pragmaStatements] so these values
/// win over `SqliteOptions.defaults()` (`busy_timeout = 30000`,
/// `wal_autocheckpoint = 1000`).
///
/// iOS NSE V2 (`ReadOnlySignalKeyStore`) opens this file concurrently, so
/// `mmap_size = 0` and a short `busy_timeout` are multi-process requirements.
///
/// [encryptionKey] — AM-1809: a SQLCipher passphrase. When set, every
/// connection (writer and each reader) runs `PRAGMA key` in [openDB], before
/// [pragmaStatements], and the open fails unless the loaded SQLite is
/// SQLCipher and the key opens the file (see [applySqlCipherKey]). `null`
/// (default, arx) keeps the plain database the iOS NSE reads.
///
/// [cipher] — AM-5081: a raw key and salt instead of a passphrase, applied the
/// same way on every connection (see [SignalKeyCipher]). The two are exclusive.
///
/// [createIfMissing] — false for a store that must already exist: no connection
/// of the pool, now or later, creates the file.
class SignalKeyOpenFactory extends DefaultSqliteOpenFactory {
  static const int busyTimeoutMs = 5000;
  static const int foregroundAutoCheckpointPages = 1000;

  final String? encryptionKey;

  final SignalKeyCipher? cipher;
  final bool createIfMissing;

  const SignalKeyOpenFactory({required super.path, this.encryptionKey, this.cipher, this.createIfMissing = true})
    : assert(encryptionKey == null || cipher == null, 'Give encryptionKey or cipher, not both');

  @override
  CommonDatabase openDB(SqliteOpenOptions options) {
    final SignalKeyCipher? raw = cipher;
    raw?.setUpIsolate?.call();
    final CommonDatabase db = createIfMissing
        ? super.openDB(options)
        : sqlite.sqlite3.open(path, mode: options.readOnly ? sqlite.OpenMode.readOnly : sqlite.OpenMode.readWrite, mutex: false);
    final String? key = encryptionKey;
    if (key != null || raw != null) {
      try {
        if (raw != null) {
          applySignalKeyCipher(db, raw);
        } else {
          applySqlCipherKey(db, key!, debugName: 'signal_keys.db');
        }
      } catch (_) {
        db.dispose();
        rethrow;
      }
    }
    return db;
  }

  /// Opens and closes one connection on the calling isolate so a bad key or a
  /// non-SQLCipher build fails here, once, with a plain [StateError].
  ///
  /// The pool's connections open on their own isolates, and sqlite_async
  /// reports an open failure there twice: to the caller as an `IsolateError`
  /// and again as an uncaught zone error. Checking first keeps that path for
  /// genuinely unexpected failures. Costs one extra key derivation at open.
  void verifyKey({bool readOnly = false}) {
    if (encryptionKey == null && cipher == null) {
      return;
    }
    // primaryConnection: true is what lets SQLite create a missing file.
    openDB(SqliteOpenOptions(primaryConnection: !readOnly, readOnly: readOnly)).dispose();
  }

  @override
  List<String> pragmaStatements(SqliteOpenOptions options) {
    return <String>[
      ...super.pragmaStatements(options),
      'PRAGMA mmap_size = 0',
      'PRAGMA busy_timeout = $busyTimeoutMs',
      'PRAGMA wal_autocheckpoint = 0',
      // AM-5305 — a checkpoint is as durable as `CypherKeyDao.writeThrough`: on Apple systems a plain sync ends in the drive's cache.
      'PRAGMA checkpoint_fullfsync = ON',
    ];
  }
}
