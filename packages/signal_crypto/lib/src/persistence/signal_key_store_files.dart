import 'dart:io';
import 'dart:typed_data';

import 'package:sqlite3/sqlite3.dart';

import 'signal_key_cipher.dart';
import 'signal_key_file_ops.dart';
import 'signal_key_store_paths.dart';

// The store files are only ever read through SQLite. Closing a descriptor of
// one's own on a database file drops every POSIX lock the process holds on it,
// including those of open connections. Existence and length come from `stat`.

const String _tombstoneMarker = 'ARX-SIGNAL-STORE-MOVED';

bool storeFileExists(String path) => FileStat.statSync(path).type == FileSystemEntityType.file;

bool storeDirectoryExists(String path) => FileStat.statSync(path).type == FileSystemEntityType.directory;

int storeFileLength(String path) {
  final FileStat stat = FileStat.statSync(path);
  return stat.type == FileSystemEntityType.file ? stat.size : -1;
}

bool storeFileHasBytes(String path) => storeFileLength(path) > 0;

/// Turns a base file that is not a database into a typed error before a pool is
/// built on it. A healthy database (a whole number of pages) is not opened.
void checkPlaintextStore(SignalKeyStorePaths paths) {
  if (storeFileLength(paths.basePath) % 512 == 0) {
    return;
  }
  if (_isNotPlaintext(paths.basePath)) {
    throw const SignalKeyStoreException(SignalKeyStoreFailure.storeUnreadable);
  }
}

void checkCipherAvailable(SignalKeyCipher cipher) {
  cipher.setUpIsolate?.call();
  final Database db = sqlite3.openInMemory();
  try {
    requireSqlCipher(db);
  } finally {
    db.dispose();
  }
}

/// Proves that the encrypted file opens with [cipher], without writing to it.
void checkEncryptedStore(SignalKeyStorePaths paths, SignalKeyCipher cipher) {
  checkCipherAvailable(cipher);
  try {
    _read(paths.encryptedPath, (Database db) => applySignalKeyCipher(db, cipher));
  } on SignalKeyStoreException catch (e) {
    if (e.failure == SignalKeyStoreFailure.wrongKey && _readsAsPlaintext(paths.encryptedPath)) {
      throw const SignalKeyStoreException(SignalKeyStoreFailure.plaintextWithKey);
    }
    rethrow;
  } on SqliteException catch (e) {
    throw SignalKeyStoreException(
      _isBusy(e) ? SignalKeyStoreFailure.inUse : SignalKeyStoreFailure.wrongKey,
      sqliteCode: e.extendedResultCode,
    );
  }
}

/// Replaces the plaintext base database with a tombstone. Only for a store
/// whose encrypted file has been verified.
///
/// The tombstone is not a database, so every opener of the old name, earlier
/// versions of this package included, fails with `SQLITE_NOTADB` and creates
/// nothing. The directory left at `<base>-shm` stops a connection that was
/// opened on the old file, and has not run a statement yet, from building a WAL
/// beside the tombstone and writing through it.
void retireBaseStore(SignalKeyStorePaths paths) {
  final String base = paths.basePath;
  if (!paths.isBaseTombstone) {
    if (storeFileHasBytes(base)) {
      _emptyWriteAheadLog(base);
    }
    final Uint8List tombstone = Uint8List(signalKeyTombstoneLength);
    tombstone.setAll(0, _tombstoneMarker.codeUnits);
    File(paths.temporaryPath)
      ..createSync()
      ..writeAsBytesSync(tombstone, flush: true);
    // Atomic replacement: the base name is never absent, empty or short.
    File(paths.temporaryPath).renameSync(base);
  }
  deleteStoreFile('$base-wal');
  deleteStoreFile('$base-journal');
  deleteStoreFile('$base-shm');
  Directory('$base-shm').createSync();
  syncParentDirectory(base);
}

/// So that no frame of the old database survives beside the tombstone.
void _emptyWriteAheadLog(String base) {
  try {
    final Database db = sqlite3.open(base, mode: OpenMode.readWrite);
    try {
      db.execute('PRAGMA busy_timeout = 5000');
      final ResultSet result = db.select('PRAGMA wal_checkpoint(TRUNCATE)');
      if (result.first.columnAt(0) != 0) {
        throw const SignalKeyStoreException(SignalKeyStoreFailure.inUse);
      }
    } finally {
      db.dispose();
    }
  } on SqliteException catch (e) {
    throw SignalKeyStoreException(
      _isBusy(e) ? SignalKeyStoreFailure.inUse : SignalKeyStoreFailure.conversionFailed,
      sqliteCode: e.extendedResultCode,
    );
  }
}

void deleteStoreFile(String path) {
  if (FileStat.statSync(path).type == FileSystemEntityType.file) {
    File(path).deleteSync();
  }
}

/// Only a successful read proves it: ciphertext fails in more than one way.
bool _readsAsPlaintext(String path) {
  try {
    _read(path, (Database db) => db.select('SELECT count(*) FROM sqlite_master'));
    return true;
  } on SqliteException {
    return false;
  }
}

/// Whether SQLite cannot read [path] as a database without a key. Anything less
/// certain (busy, I/O, damaged pages) is left to the open itself.
bool _isNotPlaintext(String path) {
  try {
    _read(path, (Database db) => db.select('SELECT count(*) FROM sqlite_master'));
    return false;
  } on SqliteException catch (e) {
    // With a plaintext header, ciphertext usually reads as an unknown format.
    return e.resultCode == 26 || e.message.contains('unsupported file format');
  }
}

bool _isBusy(SqliteException e) => e.resultCode == 5 || e.resultCode == 6;

/// Runs [body] on a connection that cannot write. Some builds (Apple's) refuse
/// a read-only open of a WAL database that has no `-wal` file; with no WAL to
/// checkpoint a writable connection that only reads changes nothing either.
void _read(String path, void Function(Database db) body) {
  void run(OpenMode mode) {
    final Database db = sqlite3.open(path, mode: mode);
    try {
      body(db);
    } finally {
      db.dispose();
    }
  }

  try {
    run(OpenMode.readOnly);
  } on Exception catch (e) {
    final int? code = switch (e) {
      SqliteException() => e.extendedResultCode,
      SignalKeyStoreException() => e.sqliteCode,
      _ => null,
    };
    if (code == null || code & 0xff != 14 || storeFileLength('$path-wal') > 0) {
      rethrow;
    }
    run(OpenMode.readWrite);
  }
}
