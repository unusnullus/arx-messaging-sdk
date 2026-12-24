// A second process for the conversion tests. Arguments:
//   convert <base> [<step to be killed at> | delay:<milliseconds>]
//   hold <path> <system|cipher>    runs one SQL statement per input line
//   write <base> <keep|reopen>     writes rows until a line arrives
import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:isolate';

import 'package:signal_crypto/src/persistence/signal_key_cipher.dart';
import 'package:signal_crypto/src/persistence/signal_store_migrator.dart';
import 'package:sqlite3/sqlite3.dart';

import 'sqlcipher_support.dart';

Future<void> main(List<String> args) async {
  switch (args[0]) {
    case 'convert':
      await _convert(args[1], args.length > 2 ? args[2] : null);
    case 'hold':
      if (args[2] == 'cipher') {
        useSqlCipher();
      }
      await _hold(args[1]);
    case 'write':
      await _write(args[1], reopen: args[2] == 'reopen');
  }
  exit(0);
}

Future<void> _convert(String base, String? kill) async {
  useSqlCipher();
  if (kill != null && kill.startsWith('delay:')) {
    final int delay = int.parse(kill.substring(6));
    // The conversion blocks this isolate, so another one pulls the trigger.
    final ReceivePort armed = ReceivePort();
    await Isolate.spawn(_killAfter, (armed.sendPort, delay));
    await armed.first;
  }
  try {
    final SignalStoreMigrationResult result = await SignalStoreMigrator.migrate(
      base,
      testCipher(),
      acquireLease: () async => () async {},
      onStep: (SignalStoreMigrationStep step) {
        if (step.name == kill) {
          Process.killPid(pid, ProcessSignal.sigkill);
          sleep(const Duration(seconds: 30));
        }
      },
    );
    stdout.writeln(result.name);
  } on SignalKeyStoreException catch (e) {
    stdout.writeln(e.failure.name);
  }
  await stdout.flush();
}

void _killAfter((SendPort, int) request) {
  request.$1.send(null);
  sleep(Duration(milliseconds: request.$2));
  Process.killPid(pid, ProcessSignal.sigkill);
}

Future<void> _hold(String path) async {
  final Database db = sqlite3.open(path, mode: OpenMode.readWrite);
  stdout.writeln('open');
  await for (final String sql in stdin.transform(utf8.decoder).transform(const LineSplitter())) {
    if (sql == '.close') {
      break;
    }
    try {
      db.select(sql);
      stdout.writeln('ok');
    } on SqliteException catch (e) {
      stdout.writeln('ERR ${e.extendedResultCode}');
    }
  }
  db.dispose();
}

/// Reports every id whose insert returned success, and the errors.
Future<void> _write(String base, {required bool reopen}) async {
  bool stop = false;
  unawaited(stdin.first.then((_) => stop = true));
  Database? db;
  final String prefix = reopen ? 'r' : 'k';
  int failures = 0;
  for (int i = 0; !stop; i++) {
    try {
      db ??= sqlite3.open(base, mode: OpenMode.readWrite)..execute('PRAGMA busy_timeout = 5000');
      db.execute('INSERT INTO CypherKey VALUES (?, ?, ?)', <Object?>[
        '$prefix$i',
        'WRITER',
        <int>[1],
      ]);
      stdout.writeln('ack $prefix$i');
    } on SqliteException {
      failures++;
    }
    if (reopen) {
      db?.dispose();
      db = null;
    }
    await Future<void>.delayed(const Duration(milliseconds: 1));
  }
  stdout.writeln('failures $failures');
  db?.dispose();
  await stdout.flush();
}
