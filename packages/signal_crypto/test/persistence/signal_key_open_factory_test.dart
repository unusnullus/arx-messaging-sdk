import 'dart:io';
import 'dart:math';

import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/persistence/signal_key_open_factory.dart';
import 'package:sqlite_async/sqlite_async.dart';
import 'package:test/test.dart';

void main() {
  test('SignalKeyOpenFactory last busy_timeout and wal_autocheckpoint win over defaults', () {
    const SignalKeyOpenFactory factory = SignalKeyOpenFactory(path: '/tmp/signal_key_open_factory_probe.db');
    final List<String> statements = factory.pragmaStatements(const SqliteOpenOptions(primaryConnection: true, readOnly: false));
    final List<String> busy = statements.where((String s) => s.contains('busy_timeout')).toList();
    expect(busy, isNotEmpty);
    expect(busy.last, contains('5000'));
    expect(busy.last, isNot(contains('30000')));
    final List<String> auto = statements.where((String s) => s.contains('wal_autocheckpoint')).toList();
    expect(auto, isNotEmpty);
    expect(auto.last, contains('0'));
  });

  test('open() applies wal_autocheckpoint = 0, busy_timeout = 5000 and checkpoint_fullfsync', () async {
    final String path = _tempDbPath();
    addTearDown(() {
      final File f = File(path);
      if (f.existsSync()) {
        f.deleteSync();
      }
    });
    final SignalKeyDatabase db = await SignalKeyDatabase.open(path);
    addTearDown(db.close);
    expect(await db.debugReadWalAutocheckpoint(), 0);
    expect(await db.debugReadBusyTimeout(), SignalKeyOpenFactory.busyTimeoutMs);
    final Object? fullCheckpoint = await db.connection.writeLock(
      (SqliteWriteContext c) async => (await c.get('PRAGMA checkpoint_fullfsync')).columnAt(0),
    );
    expect(fullCheckpoint, 1);
  });
}

String _tempDbPath() {
  final int stamp = DateTime.now().microsecondsSinceEpoch;
  final int rand = Random().nextInt(100000);
  return '${Directory.systemTemp.path}/signal_key_factory_${stamp}_$rand.db';
}
