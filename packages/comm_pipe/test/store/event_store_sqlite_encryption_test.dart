import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import '../fixtures/test_event_types.dart';

/// AM-1809 — database encryption at rest for the event store. The test host's
/// SQLite is not SQLCipher; the order and quoting of `PRAGMA key` are covered
/// by the twin helper's tests in signal_crypto. Here: the open must refuse a
/// key on a plain build instead of writing a readable file.
void main() {
  late Directory dir;
  setUp(() async => dir = await Directory.systemTemp.createTemp('event_store_encryption_test_'));
  tearDown(() async => dir.delete(recursive: true));

  test('open with a key on plain SQLite fails before the schema is written', () async {
    final String path = '${dir.path}/comm_pipe_events.db';
    const String key = 'do-not-log-me';
    final List<String> logs = <String>[];
    Object? error;
    try {
      await EventStoreSqlite.open(
        dbPath: path,
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
        encryptionKey: key,
        onLog: (LogLevel _, String m) => logs.add(m),
      );
    } catch (e) {
      error = e;
    }
    expect(error, isA<StateError>());
    expect(error.toString(), contains('not SQLCipher'));
    expect(error.toString(), isNot(contains(key)));
    expect(logs.join('\n'), isNot(contains(key)));
    final File file = File(path);
    expect(!file.existsSync() || file.lengthSync() == 0, isTrue, reason: 'no schema written');
  });

  test('open without a key is unchanged', () async {
    final EventStoreSqlite store = await EventStoreSqlite.open(
      dbPath: '${dir.path}/plain.db',
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
    );
    store.close();
  });
}
