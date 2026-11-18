import 'dart:async';
import 'dart:io';

import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import '../../utils/sec_bootstrap.dart';
import '../../utils/tool_event_types.dart';
import 'live_integration_config.dart';

Future<SecSendSession> bootstrapSession({
  required LiveIntegrationConfig config,
  required String dbPath,
  void Function(String message)? log,
}) {
  return SecSendBootstrap(
    config: config.toSecSendConfig(dbPath: dbPath),
    log: log ?? (_) {},
  ).run();
}

void assertSessionIdentity(SecSendSession session, {required String label}) {
  expect(session.publicAddress, isNotEmpty, reason: '[$label] publicAddress');
  expect(session.username, isNotEmpty, reason: '[$label] username');
}

Future<void> startAndWaitConnected(SecSendSession session, LiveIntegrationConfig config) async {
  await session.messenger.start();
  await session.messenger.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));
}

Future<void> shutdownSession(SecSendSession session) async {
  await session.messenger.shutdown();
  session.messenger.dispose();
  await session.onDispose();
}

bool isDirectMessageEnvelope(Envelope envelope) {
  return envelope.type == ToolEventTypes.directMessage || envelope.type == ToolEventTypes.userMessage;
}

/// Polls sqlite until outbound + inbound queues are empty.
Future<void> waitForQueueDrain(
  String dbPath, {
  required String label,
  Duration timeout = const Duration(seconds: 60),
  Duration pollInterval = const Duration(milliseconds: 500),
}) async {
  final DateTime deadline = DateTime.now().add(timeout);
  while (true) {
    final ({int outbound, int inbound})? counts = _readQueueCounts(dbPath);
    if (counts != null && counts.outbound == 0 && counts.inbound == 0) {
      return;
    }
    if (DateTime.now().isAfter(deadline)) {
      throw TimeoutException(
        '[$label] queue drain timed out '
        '(outbound=${counts?.outbound ?? "?"}, inbound=${counts?.inbound ?? "?"})',
        timeout,
      );
    }
    await Future<void>.delayed(pollInterval);
  }
}

({int outbound, int inbound})? _readQueueCounts(String dbPath) {
  try {
    final sqlite.Database db = sqlite.sqlite3.open(dbPath, mode: sqlite.OpenMode.readOnly);
    try {
      final int outbound = (db.select('SELECT COUNT(*) AS count FROM cp_outbound_events').first['count'] as int?) ?? 0;
      final int inbound = (db.select('SELECT COUNT(*) AS count FROM cp_inbound_events').first['count'] as int?) ?? 0;
      return (outbound: outbound, inbound: inbound);
    } finally {
      db.dispose();
    }
  } catch (_) {
    return null;
  }
}

void expectQueueTablesEmpty(String dbPath, {required String label}) {
  final File dbFile = File(dbPath);
  expect(dbFile.existsSync(), isTrue, reason: '[$label] sqlite missing at $dbPath');
  final sqlite.Database db = sqlite.sqlite3.open(dbPath);
  try {
    final int outbound = (db.select('SELECT COUNT(*) AS count FROM cp_outbound_events').first['count'] as int?) ?? 0;
    final int inbound = (db.select('SELECT COUNT(*) AS count FROM cp_inbound_events').first['count'] as int?) ?? 0;
    expect(outbound, 0, reason: '[$label] cp_outbound_events not empty');
    expect(inbound, 0, reason: '[$label] cp_inbound_events not empty');
  } finally {
    db.dispose();
  }
}
