import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// Restarts while a backlog larger than one batch waits: what couldn't be
/// handled yet is tried again after the next start.
void main() {
  late Directory dir;
  late String path;

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('comm_pipe_restart_');
    path = '${dir.path}/event_store.sqlite';
  });
  tearDown(() => dir.delete(recursive: true));

  Future<EventStoreSqlite> open() => EventStoreSqlite.open(dbPath: path, clock: SystemClock(), registry: kTestEventTypeRegistry);

  Map<String, int> byStatus() {
    final sqlite.Database db = sqlite.sqlite3.open(path);
    try {
      return <String, int>{
        for (final sqlite.Row row in db.select('SELECT status, COUNT(*) AS n FROM cp_inbound_events GROUP BY status'))
          row['status'] as String: row['n'] as int,
      };
    } finally {
      db.dispose();
    }
  }

  /// One run of the app. [end] it with the first event under way, or let it work everything off.
  Future<List<String>> run({required bool end}) async {
    final EventStoreSqlite store = await open();
    final _Codec codec = _Codec(hangs: end);
    final CodecRegistry codecs = CodecRegistry()..register(TestEventTypes.directMessage, codec);
    final MockInboundTransport transport = MockInboundTransport();
    final InboundPipe pipe = InboundPipe(
      transport: transport,
      store: store,
      codecs: codecs,
      dispatcher: Dispatcher(),
      ackOutbound: OutboundPipe(
        store: store,
        transport: MockOutboundTransport(),
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      ),
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
    );
    await pipe.start(processInterval: const Duration(hours: 1));
    if (end) {
      unawaited(pipe.processQueue());
      await codec.entered.future;
    } else {
      while (await pipe.processQueue() > 0) {}
    }
    // Without a halt before it.
    store.close();
    pipe.dispose();
    transport.dispose();

    return codec.opened;
  }

  Future<void> storeWaiting(int count) async {
    final EventStoreSqlite store = await open();
    final int now = DateTime.now().millisecondsSinceEpoch;
    for (int i = 0; i < count; i++) {
      await store.storeInbound(
        InboundEntry(
          eventId: 'e$i',
          eventName: 'direct_message',
          rawData: '{"text":"$i"}',
          senderAddr: 's1',
          timestamp: now + i,
          status: InboundEntryStatus.pending,
        ),
      );
    }
    store.close();
  }

  test('ten restarts leave the events that were not started as they are', () async {
    await storeWaiting(130);
    for (int i = 0; i < 10; i++) {
      await run(end: true);
    }

    final List<String> opened = await run(end: false);

    expect(opened.toSet().length, greaterThanOrEqualTo(128));
    expect(byStatus()['FAILED'] ?? 0, lessThanOrEqualTo(2));
  });

  test('events an earlier version stopped trying are tried again, once', () async {
    await storeWaiting(3);
    sqlite.sqlite3.open(path)
      ..execute(
        "UPDATE cp_inbound_events SET status = 'FAILED', requeue_count = 5, last_error = 'commit-ledger: exceeded requeue cap (5)' WHERE event_id != 'e2'",
      )
      ..execute("UPDATE cp_inbound_events SET status = 'FAILED', requeue_count = 5, last_error = 'decrypt-duplicate' WHERE event_id = 'e2'")
      ..dispose();

    expect((await run(end: false)).toSet(), <String>{'0', '1'});
  });

  test('an event that is started and never committed still reaches the cap', () async {
    await storeWaiting(1);
    for (int i = 0; i < 6; i++) {
      await run(end: true);
    }

    expect(await run(end: false), isEmpty);
    expect(byStatus(), <String, int>{'FAILED': 1});
  });
}

class _Codec implements EventCodec {
  _Codec({required this.hangs});

  final bool hangs;
  final Completer<void> entered = Completer<void>();
  final List<String> opened = <String>[];

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => jsonEncode(payload);

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    final Map<String, dynamic> payload = jsonDecode(encodedPayload) as Map<String, dynamic>;
    opened.add(payload['text'] as String);
    if (hangs) {
      if (!entered.isCompleted) entered.complete();
      await Completer<void>().future;
    }
    return payload;
  }
}
