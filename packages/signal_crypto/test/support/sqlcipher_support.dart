import 'dart:ffi';
import 'dart:io';
import 'dart:typed_data';

import 'package:signal_crypto/src/persistence/signal_key_cipher.dart';
import 'package:sqlite3/open.dart';

/// Tests that need SQLCipher load it from `ARX_TEST_SQLCIPHER_LIB`, or from a
/// system package when one is installed.
final String? sqlCipherLibrary = _find();

/// The `skip:` argument of those tests.
final String? sqlCipherMissing = sqlCipherLibrary == null
    ? 'SKIPPED: no SQLCipher library. Set ARX_TEST_SQLCIPHER_LIB to run the encrypted key store tests.'
    : null;

String? _find() {
  final String? configured = Platform.environment['ARX_TEST_SQLCIPHER_LIB'];
  if (configured != null && configured.isNotEmpty) {
    // A wrong path must fail, not skip.
    return configured;
  }
  const List<String> installed = <String>[
    '/opt/homebrew/opt/sqlcipher/lib/libsqlcipher.dylib',
    '/usr/local/opt/sqlcipher/lib/libsqlcipher.dylib',
    '/usr/lib/x86_64-linux-gnu/libsqlcipher.so.1',
    '/usr/lib/x86_64-linux-gnu/libsqlcipher.so.0',
  ];
  for (final String path in installed) {
    if (File(path).existsSync()) {
      return path;
    }
  }
  return null;
}

/// Points `package:sqlite3` of the calling isolate at SQLCipher.
void useSqlCipher() {
  final String? library = sqlCipherLibrary;
  if (library != null) {
    open.overrideForAll(() => DynamicLibrary.open(library));
  }
}

/// Fixed synthetic key material.
SignalKeyCipher testCipher({int keyByte = 0xab, int saltByte = 0xcd}) => SignalKeyCipher(
  key: Uint8List.fromList(List<int>.filled(32, keyByte)),
  salt: Uint8List.fromList(List<int>.filled(16, saltByte)),
  setUpIsolate: useSqlCipher,
);
