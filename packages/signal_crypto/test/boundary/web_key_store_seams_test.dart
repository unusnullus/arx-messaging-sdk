import 'dart:io';

import 'package:signal_crypto/src/persistence/signal_key_cipher.dart';
import 'package:signal_crypto/src/persistence/signal_key_store_files.dart' as files_io;
import 'package:signal_crypto/src/persistence/signal_key_store_files_web.dart' as files_web;
import 'package:signal_crypto/src/persistence/signal_key_store_paths.dart';
import 'package:signal_crypto/src/persistence/signal_store_migrator.dart' as migrator_io;
import 'package:signal_crypto/src/persistence/signal_store_migrator_web.dart' as migrator_web;
import 'package:test/test.dart';

/// AM-5081 — a browser build of this package reaches no key store file code. The VM never selects a web arm, so the
/// seams are read as text, and each web arm's signatures are held to the native arm's at compile time.
void main() {
  const String persistence = 'lib/src/persistence';
  final RegExp directive = RegExp(r'^\s*(?:import|export)\b[^;]*;', multiLine: true);
  List<String> directives(File file) => directive.allMatches(file.readAsStringSync()).map((RegExpMatch m) => m.group(0)!.trim()).toList();

  test('native file code is imported only behind a web arm, or by native file code', () {
    const Map<String, String> webArms = <String, String>{
      'signal_key_store_files.dart': 'signal_key_store_files_web.dart',
      'signal_store_migrator.dart': 'signal_store_migrator_web.dart',
    };
    const Set<String> native = <String>{'signal_key_file_ops.dart', 'signal_key_store_files.dart', 'signal_store_migrator.dart'};
    final RegExp nativeUri = RegExp("['\"/](${native.map(RegExp.escape).join('|')})['\"]");

    int seams = 0;
    for (final File file in Directory('lib').listSync(recursive: true).whereType<File>().where((File f) => f.path.endsWith('.dart'))) {
      if (native.contains(file.uri.pathSegments.last)) continue;
      for (final String line in directives(file)) {
        final String? target = nativeUri.firstMatch(line)?.group(1);
        if (target == null) continue;
        seams++;
        expect(line, contains('if (dart.library.js_interop)'), reason: file.path);
        expect(line, contains(webArms[target] ?? 'no web arm'), reason: file.path);
      }
    }
    expect(seams, 3);
  });

  test('the web arms import nothing native', () {
    for (final String name in <String>[
      'signal_key_store_files_web.dart',
      'signal_store_migrator_web.dart',
      'signal_store_migration_types.dart',
    ]) {
      expect(
        directives(File('$persistence/$name')).where((String line) => line.contains('dart:') || line.contains('package:')),
        isEmpty,
        reason: name,
      );
    }
  });

  test('each web arm has the native signatures, and says that it is unsupported', () {
    const List<bool Function(String)> booleans = <bool Function(String)>[
      files_io.storeFileExists,
      files_web.storeFileExists,
      files_io.storeDirectoryExists,
      files_web.storeDirectoryExists,
      files_io.storeFileHasBytes,
      files_web.storeFileHasBytes,
    ];
    const List<int Function(String)> lengths = <int Function(String)>[files_io.storeFileLength, files_web.storeFileLength];
    const List<void Function(SignalKeyStorePaths)> checks = <void Function(SignalKeyStorePaths)>[
      files_io.checkPlaintextStore,
      files_web.checkPlaintextStore,
      files_io.retireBaseStore,
      files_web.retireBaseStore,
    ];
    const List<void Function(SignalKeyCipher)> ciphers = <void Function(SignalKeyCipher)>[
      files_io.checkCipherAvailable,
      files_web.checkCipherAvailable,
    ];
    const List<void Function(SignalKeyStorePaths, SignalKeyCipher)> stores = <void Function(SignalKeyStorePaths, SignalKeyCipher)>[
      files_io.checkEncryptedStore,
      files_web.checkEncryptedStore,
    ];
    const List<void Function(String)> deletes = <void Function(String)>[files_io.deleteStoreFile, files_web.deleteStoreFile];
    expect(<int>[booleans.length, lengths.length, checks.length, ciphers.length, stores.length, deletes.length], everyElement(isPositive));

    final List<Function> migrate = <Function>[migrator_io.SignalStoreMigrator.migrate, migrator_web.SignalStoreMigrator.migrate];
    final List<Function> clear = <Function>[
      migrator_io.SignalStoreMigrator.clearStaleFence,
      migrator_web.SignalStoreMigrator.clearStaleFence,
    ];
    expect(migrate.first.runtimeType, migrate.last.runtimeType);
    expect(clear.first.runtimeType, clear.last.runtimeType);

    expect(() => files_web.storeFileExists('signal_keys.db'), throwsUnsupportedError);
    expect(
      () => migrator_web.SignalStoreMigrator.clearStaleFence('signal_keys.db', acquireLease: () async => null),
      throwsUnsupportedError,
    );
  });
}
