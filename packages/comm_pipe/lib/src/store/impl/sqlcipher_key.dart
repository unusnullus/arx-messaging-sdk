import 'package:sqlite3/common.dart';

/// Database encryption at rest (AM-1809, xmessenger-android prerequisite).
///
/// Twin of `signal_crypto/lib/src/persistence/sqlcipher_key.dart` (signal_crypto
/// does not depend on comm_pipe); keep the two in sync.
///
/// Applies a SQLCipher passphrase to a connection that has just been opened.
/// It must run before any other statement on that connection, including the
/// setup pragmas: SQLCipher reads the file header on the first statement that
/// touches the database.
///
/// Two checks follow the `PRAGMA key`, so a misconfiguration fails at open
/// instead of leaving the data readable:
///
/// 1. `PRAGMA cipher_version` must return a value. Plain SQLite ignores
///    `PRAGMA key` without an error, so without this check an app built
///    against `sqlite3_flutter_libs` instead of `sqlcipher_flutter_libs` would
///    write an unencrypted file while the host believes it is encrypted.
/// 2. `SELECT count(*) FROM sqlite_master` must succeed. A wrong key, or an
///    existing plaintext file opened with a key, fails here with
///    `SQLITE_NOTADB` instead of later in a migration.
///
/// [key] is a passphrase: SQLCipher derives the page key from it with its
/// KDF, as Room's `SupportFactory` does on Android. It never appears in an
/// error message or log: `SqliteException.toString()` includes the causing
/// statement, so failures of the `PRAGMA key` itself are rethrown without it.
void applySqlCipherKey(CommonDatabase db, String key, {required String debugName}) {
  if (key.isEmpty) {
    throw ArgumentError('SQLCipher key for $debugName must not be empty');
  }
  if (key.contains('\u0000')) {
    throw ArgumentError('SQLCipher key for $debugName must not contain NUL');
  }
  final String escaped = key.replaceAll("'", "''");
  try {
    db.execute("PRAGMA key = '$escaped'");
  } on SqliteException catch (e) {
    throw StateError('PRAGMA key failed for $debugName (code ${e.extendedResultCode})');
  }

  final ResultSet version = db.select('PRAGMA cipher_version');
  final Object? value = version.isEmpty ? null : version.first.columnAt(0);
  if (value is! String || value.isEmpty) {
    throw StateError(
      'An encryption key was given for $debugName, but the loaded SQLite library is not SQLCipher. '
      'Build with sqlcipher_flutter_libs instead of sqlite3_flutter_libs.',
    );
  }

  try {
    db.select('SELECT count(*) FROM sqlite_master');
  } on SqliteException catch (e) {
    throw StateError('SQLCipher key does not open $debugName (code ${e.extendedResultCode}): wrong key, or the file is not encrypted');
  }
}
