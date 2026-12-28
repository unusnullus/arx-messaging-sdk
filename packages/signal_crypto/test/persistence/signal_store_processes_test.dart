import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:isolate';

import 'package:signal_crypto/src/persistence/signal_key_cipher.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/persistence/signal_key_store_paths.dart';
import 'package:signal_crypto/src/persistence/signal_store_migrator.dart';
import 'package:sqlite3/sqlite3.dart';
import 'package:test/test.dart';

import '../support/sqlcipher_support.dart';
import '../support/store_fixtures.dart';

Future<Future<void> Function()?> _lease() async => () async {};

const List<String> _rowWrites = <String>[
  "INSERT INTO CypherKey VALUES ('stale', 'SESSION', x'01')",
  "UPDATE CypherKey SET key = x'02' WHERE id = 'id1'",
  "DELETE FROM CypherKey WHERE id = 'id2'",
];

/// Writes the fence's triggers do not cover. On a store at the converted schema
/// version an opener issues only [_writeThrough], which changes nothing.
const List<String> _schemaWrites = <String>['CREATE TABLE stale_table (x)', 'PRAGMA user_version = 9', _writeThrough];

/// AM-5305 — what `CypherKeyDao.writeThrough` commits, which an opener does at any version.
const String _writeThrough = 'PRAGMA user_version = 1';

/// A connection that was opened on the plaintext file before the conversion.
abstract class _Holder {
  Future<String> run(String sql);
  Future<void> close();
}

class _SameIsolate implements _Holder {
  _SameIsolate(String path) : _db = sqlite3.open(path, mode: OpenMode.readWrite);

  final Database _db;

  @override
  Future<String> run(String sql) async {
    try {
      _db.select(sql);
      return 'ok';
    } on SqliteException catch (e) {
      return 'ERR ${e.extendedResultCode}';
    }
  }

  @override
  Future<void> close() async => _db.dispose();
}

class _Lines {
  _Lines(Stream<List<int>> stream) : _lines = StreamIterator<String>(stream.transform(utf8.decoder).transform(const LineSplitter()));

  final StreamIterator<String> _lines;

  Future<String?> next() async => await _lines.moveNext() ? _lines.current : null;
}

Future<Process> _child(List<String> args) async {
  final Process process = await Process.start(Platform.resolvedExecutable, <String>['test/support/store_child.dart', ...args]);
  unawaited(process.stderr.transform(utf8.decoder).forEach(stderr.write));
  return process;
}

class _OtherProcess implements _Holder {
  _OtherProcess._(this._process, this._lines);

  static Future<_OtherProcess> open(String path) async {
    final Process process = await _child(<String>['hold', path, 'system']);
    final _Lines lines = _Lines(process.stdout);
    expect(await lines.next(), 'open');
    return _OtherProcess._(process, lines);
  }

  final Process _process;
  final _Lines _lines;

  @override
  Future<String> run(String sql) async {
    _process.stdin.writeln(sql);
    return (await _lines.next())!;
  }

  @override
  Future<void> close() async {
    _process.stdin.writeln('.close');
    await _process.exitCode;
  }
}

void main() {
  if (sqlCipherMissing != null) {
    test('conversion with other processes', () {}, skip: sqlCipherMissing);
    return;
  }
  useSqlCipher();

  late Directory dir;
  late String base;
  late SignalKeyStorePaths paths;

  setUp(() {
    dir = Directory.systemTemp.createTempSync('signal_store_mp_');
    base = '${dir.path}/signal_keys.db';
    paths = SignalKeyStorePaths(base);
    createPlainStore(base);
  });
  tearDown(() => dir.deleteSync(recursive: true));

  Database keyed() {
    final Database db = sqlite3.open(paths.encryptedPath);
    applySignalKeyCipher(db, testCipher());
    return db;
  }

  List<String> ids() {
    final Database db = keyed();
    try {
      expect(db.select('PRAGMA integrity_check').first.columnAt(0), 'ok');
      expect(db.select('PRAGMA cipher_integrity_check'), isEmpty);
      return <String>[for (final Row row in db.select('SELECT id FROM CypherKey')) row.columnAt(0) as String];
    } finally {
      db.dispose();
    }
  }

  /// What an earlier version of this package does with the base name: open with
  /// CREATE, switch to WAL, create the schema.
  void expectNothingCreatable() {
    final Database old = sqlite3.open(base);
    addTearDown(old.dispose);
    for (final String sql in <String>['PRAGMA journal_mode = WAL', 'PRAGMA user_version', 'CREATE TABLE IF NOT EXISTS CypherKey (id)']) {
      expect(() => old.select(sql), throwsA(isA<SqliteException>().having((SqliteException e) => e.resultCode, 'code', 26)));
    }
    expect(paths.isBaseRetired, isTrue);
    expect(FileStat.statSync('$base-wal').size, lessThanOrEqualTo(0));
  }

  /// [used]: the handle had read the file before. It then holds the old WAL,
  /// which is unlinked, so a schema write may be accepted into nothing.
  Future<void> expectStaleHandleHarmless(_Holder holder, {required bool used}) async {
    final Database owner = keyed()..execute('PRAGMA wal_autocheckpoint = 0');
    addTearDown(owner.dispose);
    owner.execute("UPDATE CypherKey SET key = x'cafe' WHERE id = 'id150'");

    for (final String sql in <String>[..._rowWrites, ..._schemaWrites]) {
      final String result = await holder.run(sql);
      if (!used || _rowWrites.contains(sql)) {
        expect(result, startsWith('ERR'), reason: sql);
      }
    }
    await holder.run('PRAGMA wal_checkpoint(PASSIVE)');
    await holder.run('PRAGMA wal_checkpoint(TRUNCATE)');
    owner.select('PRAGMA wal_checkpoint(FULL)');
    owner.execute("UPDATE CypherKey SET key = x'beef' WHERE id = 'id10'");
    await holder.close();

    expect(owner.select("SELECT hex(key) FROM CypherKey WHERE id = 'id150'").first.columnAt(0), 'CAFE');
    final List<String> after = ids();
    expect(after, hasLength(200));
    expect(after, isNot(contains('stale')));
    expectNothingCreatable();
    await expectLater(
      SignalKeyDatabase.open(base),
      throwsA(
        isA<SignalKeyStoreException>().having(
          (SignalKeyStoreException e) => e.failure,
          'failure',
          SignalKeyStoreFailure.encryptedWithoutKey,
        ),
      ),
    );
  }

  Future<SignalStoreMigrationResult> migrate({void Function(SignalStoreMigrationStep)? onStep}) =>
      SignalStoreMigrator.migrate(base, testCipher(), acquireLease: _lease, onStep: onStep);

  final Map<String, Future<_Holder> Function(String)> places = <String, Future<_Holder> Function(String)>{
    'the same isolate': (String path) async => _SameIsolate(path),
    'another process': _OtherProcess.open,
  };

  for (final MapEntry<String, Future<_Holder> Function(String)> place in places.entries) {
    group('a handle in ${place.key}', () {
      test('idle but used', () async {
        final _Holder holder = await place.value(base);
        expect(await holder.run('SELECT count(*) FROM CypherKey'), 'ok');
        expect(await migrate(), SignalStoreMigrationResult.converted);
        await expectStaleHandleHarmless(holder, used: true);
      });

      test('opened with no statement yet', () async {
        final _Holder holder = await place.value(base);
        expect(await migrate(), SignalStoreMigrationResult.converted);
        await expectStaleHandleHarmless(holder, used: false);
      });
    });
  }

  for (final bool warm in <bool>[true, false]) {
    test('a writer queued on busy_timeout in another process (${warm ? 'used' : 'first statement'}) is refused', () async {
      final _Holder holder = await _OtherProcess.open(base);
      expect(await holder.run('PRAGMA busy_timeout = 20000'), 'ok');
      if (warm) {
        expect(await holder.run('SELECT count(*) FROM CypherKey'), 'ok');
      }
      Future<String>? queued;
      await migrate(
        onStep: (SignalStoreMigrationStep step) {
          if (step == SignalStoreMigrationStep.writersHeld) {
            queued = holder.run("INSERT INTO CypherKey VALUES ('queued', 'SESSION', x'01')");
            // Lets the line reach the child, which then waits for the lock.
            sleep(const Duration(milliseconds: 500));
          }
        },
      );
      expect(await queued, startsWith('ERR'));
      // It has run a statement by now, so it holds the old WAL.
      await expectStaleHandleHarmless(holder, used: true);
    });
  }

  test('a writer queued on busy_timeout in another isolate is refused', () async {
    final ReceivePort port = ReceivePort();
    final StreamIterator<Object?> messages = StreamIterator<Object?>(port);
    await Isolate.spawn(_queuedWriter, (port.sendPort, base));
    await messages.moveNext();
    final SendPort go = messages.current! as SendPort;
    await migrate(
      onStep: (SignalStoreMigrationStep step) {
        if (step == SignalStoreMigrationStep.writersHeld) {
          go.send(null);
          sleep(const Duration(milliseconds: 500));
        }
      },
    );
    await messages.moveNext();
    expect(messages.current, startsWith('ERR'));
    port.close();
    expect(ids(), isNot(contains('queued')));
    expectNothingCreatable();
  });

  for (final bool reopen in <bool>[false, true]) {
    test('every acknowledged write of a looping process survives (${reopen ? 'reopening' : 'one handle'})', () async {
      final Process writer = await _child(<String>['write', base, reopen ? 'reopen' : 'keep']);
      final List<String> output = <String>[];
      final Completer<void> writing = Completer<void>();
      final Future<void> read = writer.stdout.transform(utf8.decoder).transform(const LineSplitter()).forEach((String line) {
        output.add(line);
        if (output.length > 20 && !writing.isCompleted) {
          writing.complete();
        }
      });
      await writing.future;

      // A step pause gives the writer room to run between the stages.
      SignalStoreMigrationResult? result;
      for (int attempt = 0; attempt < 20 && result == null; attempt++) {
        try {
          result = await migrate(onStep: (_) => sleep(const Duration(milliseconds: 100)));
        } on SignalKeyStoreException catch (e) {
          // The writer can keep the checkpoint from finishing; then retry.
          expect(e.failure, SignalKeyStoreFailure.inUse);
        }
      }
      expect(result, SignalStoreMigrationResult.converted);
      await Future<void>.delayed(const Duration(milliseconds: 500));
      writer.stdin.writeln('stop');
      await read;
      await writer.exitCode;

      final List<String> acknowledged = <String>[
        for (final String line in output)
          if (line.startsWith('ack ')) line.substring(4),
      ];
      final Set<String> stored = ids().toSet();
      expect(acknowledged, isNotEmpty);
      expect(acknowledged.where((String id) => !stored.contains(id)), isEmpty);
      expect(int.parse(output.last.split(' ').last), greaterThan(0), reason: 'the writer must have met the fence or the tombstone');
      expectNothingCreatable();
    });
  }

  test('two migrators at once', () async {
    final List<Process> migrators = await Future.wait(<Future<Process>>[
      _child(<String>['convert', base]),
      _child(<String>['convert', base]),
    ]);
    final List<String> results = await Future.wait(<Future<String>>[
      for (final Process process in migrators) process.stdout.transform(utf8.decoder).join().then((String s) => s.trim()),
    ]);
    expect(results, contains(anyOf('converted', 'alreadyEncrypted')));
    expect(results, everyElement(anyOf('converted', 'alreadyEncrypted', 'inUse')));
    // Whatever the loser did, a later run finds the job done.
    expect(await migrate(), SignalStoreMigrationResult.alreadyEncrypted);
    expect(ids(), hasLength(200));
    expectNothingCreatable();
  });

  Future<void> expectRecovered() async {
    if (paths.kind == SignalKeyStoreKind.plaintext) {
      // The next foreground start with the rollout off: the store must work.
      await SignalStoreMigrator.clearStaleFence(base, acquireLease: _lease);
      expect(File(paths.temporaryPath).existsSync(), isFalse);
      final Database db = sqlite3.open(base);
      db.execute("INSERT INTO CypherKey VALUES ('sent', 'SESSION', x'01')");
      db.dispose();
    }
    final Set<String> expected = paths.kind == SignalKeyStoreKind.plaintext
        ? <String>{for (int i = 0; i < _rows(base); i++) 'id$i', 'sent'}
        : <String>{};
    expect(await migrate(), anyOf(SignalStoreMigrationResult.converted, SignalStoreMigrationResult.alreadyEncrypted));
    final Set<String> stored = ids().toSet();
    expect(stored, containsAll(expected));
    expect(stored, containsAll(<String>['id0', 'id199']));
    expect(filesContaining(dir, marker), isEmpty);
    expect(File(paths.temporaryPath).existsSync(), isFalse);
    expectNothingCreatable();
  }

  for (final SignalStoreMigrationStep step in SignalStoreMigrationStep.values) {
    test('killed at ${step.name}', () async {
      final Process process = await _child(<String>['convert', base, step.name]);
      unawaited(process.stdout.drain<void>());
      expect(await process.exitCode, isNot(0));
      await expectRecovered();
    });
  }

  test('killed at random points, including inside the export', () async {
    dir.listSync().forEach((FileSystemEntity e) => e.deleteSync(recursive: true));
    createPlainStore(base, rows: 4000);
    // Each run is killed a little later than the one before.
    for (int delay = 0; delay < 400 && paths.isBaseRetired == false; delay += 15) {
      final Process process = await _child(<String>['convert', base, 'delay:$delay']);
      unawaited(process.stdout.drain<void>());
      await process.exitCode;
      if (paths.kind == SignalKeyStoreKind.plaintext) {
        await SignalStoreMigrator.clearStaleFence(base, acquireLease: _lease);
        final Database db = sqlite3.open(base);
        expect(db.select('PRAGMA integrity_check').first.columnAt(0), 'ok');
        expect(db.select('SELECT count(*) FROM CypherKey').first.columnAt(0), 4000);
        db.dispose();
      }
    }
    expect(await migrate(), anyOf(SignalStoreMigrationResult.converted, SignalStoreMigrationResult.alreadyEncrypted));
    expect(ids(), hasLength(4000));
    expect(filesContaining(dir, marker), isEmpty);
  }, timeout: const Timeout(Duration(minutes: 3)));
}

int _rows(String path) {
  final Database db = sqlite3.open(path);
  try {
    return (db.select("SELECT count(*) FROM CypherKey WHERE id LIKE 'id%'").first.columnAt(0) as int);
  } finally {
    db.dispose();
  }
}

Future<void> _queuedWriter((SendPort, String) request) async {
  final Database db = sqlite3.open(request.$2, mode: OpenMode.readWrite)..execute('PRAGMA busy_timeout = 20000');
  db.select('SELECT count(*) FROM CypherKey');
  final ReceivePort go = ReceivePort();
  request.$1.send(go.sendPort);
  await go.first;
  String result = 'ok';
  try {
    db.execute("INSERT INTO CypherKey VALUES ('queued', 'SESSION', x'01')");
  } on SqliteException catch (e) {
    result = 'ERR ${e.extendedResultCode}';
  }
  db.dispose();
  request.$1.send(result);
}
