import 'dart:io';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/src/persistence/sqlcipher_key.dart';
import 'package:sqlite3/common.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

/// AM-1809 — database encryption at rest. The test host's SQLite is not
/// SQLCipher, so real encryption is checked on an Android build with
/// `sqlcipher_flutter_libs`. Here: the statement order and quoting (through a
/// recording fake), and the guards that must fire on a plain SQLite build.
void main() {
  group('applySqlCipherKey (recording fake)', () {
    test('PRAGMA key is the first statement, then the cipher and key checks', () {
      final _RecordingDb db = _RecordingDb(cipherVersion: '4.6.1 community');
      applySqlCipherKey(db, 'secret', debugName: 'test.db');
      expect(db.statements, <String>["PRAGMA key = 'secret'", 'PRAGMA cipher_version', 'SELECT count(*) FROM sqlite_master']);
    });

    test('single quotes in the passphrase are escaped', () {
      final _RecordingDb db = _RecordingDb(cipherVersion: '4.6.1 community');
      applySqlCipherKey(db, "it's", debugName: 'test.db');
      expect(db.statements.first, "PRAGMA key = 'it''s'");
    });

    test('a non-SQLCipher library is rejected', () {
      final _RecordingDb db = _RecordingDb(cipherVersion: null);
      expect(() => applySqlCipherKey(db, 'secret', debugName: 'test.db'), throwsA(isA<StateError>()));
    });

    test('empty and NUL-containing keys are rejected before any statement', () {
      final _RecordingDb db = _RecordingDb(cipherVersion: '4.6.1');
      expect(() => applySqlCipherKey(db, '', debugName: 'test.db'), throwsArgumentError);
      expect(() => applySqlCipherKey(db, 'a\u0000b', debugName: 'test.db'), throwsArgumentError);
      expect(db.statements, isEmpty);
    });
  });

  group('plain SQLite build (this host)', () {
    late Directory dir;
    setUp(() async => dir = await Directory.systemTemp.createTemp('sqlcipher_key_test_'));
    tearDown(() async => dir.delete(recursive: true));

    test('host SQLite is not SQLCipher (precondition)', () {
      final sqlite.Database db = sqlite.sqlite3.openInMemory();
      addTearDown(db.dispose);
      expect(db.select('PRAGMA cipher_version'), isEmpty);
    });

    test('SignalKeyDatabase.open with a key fails instead of writing plaintext', () async {
      final String path = '${dir.path}/signal_keys.db';
      const String key = 'do-not-log-me';
      Object? error;
      try {
        await SignalKeyDatabase.open(path, encryptionKey: key);
      } catch (e) {
        error = e;
      }
      // verifyKey fails on the calling isolate: a plain StateError, not
      // sqlite_async's IsolateError plus an uncaught zone error.
      expect(error, isA<StateError>());
      expect(error.toString(), contains('not SQLCipher'));
      expect(error.toString(), isNot(contains(key)));
      final File file = File(path);
      expect(!file.existsSync() || file.lengthSync() == 0, isTrue, reason: 'no schema written');
    });

    test('SignalKeyDatabase.open without a key is unchanged', () async {
      final SignalKeyDatabase db = await SignalKeyDatabase.open('${dir.path}/plain.db');
      await db.close();
    });
  });
}

/// Records every statement; answers `PRAGMA cipher_version` with
/// [cipherVersion] (no row when `null`) and everything else with one row.
class _RecordingDb implements CommonDatabase {
  _RecordingDb({required this.cipherVersion});

  final String? cipherVersion;
  final List<String> statements = <String>[];

  @override
  void execute(String sql, [List<Object?> parameters = const <Object?>[]]) => statements.add(sql);

  @override
  ResultSet select(String sql, [List<Object?> parameters = const <Object?>[]]) {
    statements.add(sql);
    if (sql == 'PRAGMA cipher_version') {
      final String? v = cipherVersion;
      return ResultSet(
        <String>['cipher_version'],
        null,
        <List<Object?>>[
          if (v != null) <Object?>[v],
        ],
      );
    }
    return ResultSet(
      <String>['count(*)'],
      null,
      <List<Object?>>[
        <Object?>[0],
      ],
    );
  }

  @override
  dynamic noSuchMethod(Invocation invocation) => throw UnimplementedError(invocation.memberName.toString());
}
