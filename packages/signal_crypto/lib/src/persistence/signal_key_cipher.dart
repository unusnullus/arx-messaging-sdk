import 'dart:typed_data';

import 'package:sqlite3/common.dart';

/// Why a Signal key database could not be opened or converted.
enum SignalKeyStoreFailure {
  /// A cipher was given, but the loaded SQLite library is not SQLCipher.
  cipherUnavailable,

  /// The encrypted file is not readable with this key and salt, or is damaged.
  wrongKey,

  /// The file under the encrypted name is a plaintext database.
  plaintextWithKey,

  /// The store is encrypted and no cipher was given.
  encryptedWithoutKey,

  /// There is no store, and this opener may not create one.
  storeMissing,

  /// The base name holds no database and there is no encrypted file: the
  /// tombstone of a conversion whose result is gone, or a damaged file.
  storeUnreadable,

  /// Another connection, or another conversion, holds the file.
  inUse,

  /// The plaintext database does not pass `integrity_check`.
  sourceDamaged,

  /// The plaintext database is not at the schema version this code converts.
  unsupportedSchema,

  /// The conversion did not complete. No data was lost; run it again.
  conversionFailed,
}

/// A typed open or conversion failure. It carries no key, SQL or row data.
class SignalKeyStoreException implements Exception {
  final SignalKeyStoreFailure failure;

  /// SQLite extended result code, when SQLite reported the failure.
  final int? sqliteCode;

  const SignalKeyStoreException(this.failure, {this.sqliteCode});

  @override
  String toString() => 'SignalKeyStoreException(${failure.name}${sqliteCode == null ? '' : ', sqlite $sqliteCode'})';
}

/// SQLCipher configuration of an encrypted Signal key database.
///
/// Every reader of the file (this package, a native push core, an app
/// extension) must check that `PRAGMA cipher_version` returns a value, then
/// apply these statements, in this order, before any other statement:
///
/// ```sql
/// PRAGMA key = "x'<64 hex digits of key><32 hex digits of salt>'";
/// PRAGMA cipher_compatibility = 4;
/// PRAGMA cipher_page_size = 4096;
/// PRAGMA cipher_hmac_algorithm = HMAC_SHA512;
/// PRAGMA cipher_kdf_algorithm = PBKDF2_HMAC_SHA512;
/// PRAGMA cipher_plaintext_header_size = 32;
/// ```
///
/// The first 32 bytes of the file stay plaintext, so iOS recognises a SQLite
/// database and lets a suspended process keep its WAL lock. SQLite therefore
/// cannot store the salt in the file: the host keeps [salt] with the key.
/// Losing either one loses the database.
final class SignalKeyCipher {
  static const int keyLength = 32;
  static const int saltLength = 16;
  static const int plaintextHeaderSize = 32;

  final Uint8List _key;
  final Uint8List _salt;

  /// Makes the SQLCipher library the one `package:sqlite3` loads, typically
  /// with `open.overrideFor`. Runs before each connection is opened, on the
  /// isolate that opens it, so it must be a top-level or static function and
  /// safe to call repeatedly. `null` when the default loader already resolves
  /// to SQLCipher.
  final void Function()? setUpIsolate;

  /// [key] is a raw 256-bit key, not a passphrase; [salt] is 16 random bytes.
  /// Both are copied.
  SignalKeyCipher({required Uint8List key, required Uint8List salt, this.setUpIsolate})
    : _key = _copy(key, keyLength, 'key'),
      _salt = _copy(salt, saltLength, 'salt');

  static Uint8List _copy(Uint8List bytes, int length, String name) {
    if (bytes.length != length) {
      // Never ArgumentError.value: it prints the bytes.
      throw ArgumentError('SignalKeyCipher $name must be $length bytes');
    }
    return Uint8List.fromList(bytes);
  }

  /// SQLCipher raw-key form, `x'…'`. Secret: pass it to `PRAGMA key` or bind it
  /// to `ATTACH … KEY` only; never log it.
  String get sqlCipherRawKey {
    final StringBuffer out = StringBuffer("x'");
    for (final int byte in _key.followedBy(_salt)) {
      out.write(byte.toRadixString(16).padLeft(2, '0'));
    }
    out.write("'");
    return out.toString();
  }

  /// The settings that follow the key, for [schema] (`''` or `'name.'`).
  static List<String> settingStatements([String schema = '']) => <String>[
    // An attached database has no compatibility pragma of its own; the
    // settings below are the ones level 4 stands for.
    if (schema.isEmpty) 'PRAGMA cipher_compatibility = 4',
    'PRAGMA ${schema}cipher_page_size = 4096',
    'PRAGMA ${schema}cipher_hmac_algorithm = HMAC_SHA512',
    'PRAGMA ${schema}cipher_kdf_algorithm = PBKDF2_HMAC_SHA512',
    'PRAGMA ${schema}cipher_plaintext_header_size = $plaintextHeaderSize',
  ];

  @override
  String toString() => 'SignalKeyCipher(redacted)';
}

/// Throws unless [db] is served by SQLCipher. Touches no database file.
void requireSqlCipher(CommonDatabase db) {
  final ResultSet rows = db.select('PRAGMA cipher_version');
  final Object? version = rows.isEmpty ? null : rows.first.columnAt(0);
  if (version is! String || version.isEmpty) {
    throw const SignalKeyStoreException(SignalKeyStoreFailure.cipherUnavailable);
  }
}

/// Keys a connection that has just been opened and proves the key reads it.
///
/// Fails closed: without SQLCipher the key is not sent to the library and
/// nothing is written.
void applySignalKeyCipher(CommonDatabase db, SignalKeyCipher cipher) {
  requireSqlCipher(db);
  try {
    // The literal holds only hex digits, x and quotes. A failure is rethrown
    // without the statement, which SqliteException would otherwise print.
    db.execute('PRAGMA key = "${cipher.sqlCipherRawKey}"');
    for (final String statement in SignalKeyCipher.settingStatements()) {
      db.execute(statement);
    }
    db.select('SELECT count(*) FROM sqlite_master');
  } on SqliteException catch (e) {
    final bool busy = e.resultCode == 5 || e.resultCode == 6;
    throw SignalKeyStoreException(busy ? SignalKeyStoreFailure.inUse : SignalKeyStoreFailure.wrongKey, sqliteCode: e.extendedResultCode);
  }
}
