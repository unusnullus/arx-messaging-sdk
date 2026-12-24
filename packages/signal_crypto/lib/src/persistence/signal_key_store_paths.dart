import 'signal_key_store_files.dart' if (dart.library.js_interop) 'signal_key_store_files_web.dart';

/// Which file holds a Signal key store.
enum SignalKeyStoreKind {
  /// `<stem>.enc.db` exists. Open it keyed; never look at the base file.
  encrypted,

  /// Only the base file exists. Open it without a key and without creating it.
  /// If it is not a database, it is the tombstone of a converted store: look
  /// for the encrypted file once more, then fail.
  plaintext,

  /// Neither exists. Only an explicit "create store" path may create one.
  missing,
}

/// The names one Signal key store can have. Hosts pass [basePath] everywhere
/// (`<stem>.db`); the file name alone decides whether a store is encrypted.
///
/// Every native reader of the store has to implement the same [kind] rule.
final class SignalKeyStorePaths {
  static const String _plainExtension = '.db';
  static const String _encryptedExtension = '.enc.db';

  final String basePath;

  /// Accepts either name of a store.
  SignalKeyStorePaths(String path)
    : basePath = path.endsWith(_encryptedExtension)
          ? '${path.substring(0, path.length - _encryptedExtension.length)}$_plainExtension'
          : path;

  String get _stem => basePath.endsWith(_plainExtension) ? basePath.substring(0, basePath.length - _plainExtension.length) : basePath;

  String get encryptedPath => '$_stem$_encryptedExtension';

  /// The conversion's working file.
  String get temporaryPath => '$_stem.enc-tmp';

  /// An empty database whose lock serialises conversions. Never deleted by the
  /// conversion.
  String get conversionLockPath => '$_stem.enc-lock';

  /// Every file system entry the store can own, for removal, moves, backup
  /// exclusion and file protection. `<base>-shm` of a converted store is an
  /// empty **directory**; delete it as one.
  List<String> get allPaths => <String>[
    for (final String path in <String>[basePath, encryptedPath, temporaryPath, conversionLockPath])
      for (final String suffix in const <String>['', '-journal', '-wal', '-shm']) '$path$suffix',
  ];

  SignalKeyStoreKind get kind {
    if (storeFileExists(encryptedPath)) {
      return SignalKeyStoreKind.encrypted;
    }
    return storeFileHasBytes(basePath) ? SignalKeyStoreKind.plaintext : SignalKeyStoreKind.missing;
  }

  /// Whether the base file has been replaced by the tombstone. Read from its
  /// length alone, which no SQLite database can have.
  bool get isBaseTombstone => storeFileLength(basePath) == signalKeyTombstoneLength;

  /// Whether retiring the base name is complete: the tombstone, and the
  /// directory that keeps a WAL from being built beside it.
  bool get isBaseRetired => isBaseTombstone && storeDirectoryExists('$basePath-shm');

  /// Never prints the path: it can name an account.
  @override
  String toString() => 'SignalKeyStorePaths';
}

/// Length of the tombstone: one byte more than a page, so that it is never
/// empty (SQLite treats an empty file as a new database) nor a database.
const int signalKeyTombstoneLength = 4097;
