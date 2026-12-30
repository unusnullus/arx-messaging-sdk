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

  InboundPipe pipeOn(EventStore store, _Codec codec, {Future<bool> Function(String)? wasHandledElsewhere}) {
    final CodecRegistry codecs = CodecRegistry()..register(TestEventTypes.directMessage, codec);
    return InboundPipe(
      transport: MockInboundTransport(),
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
      wasHandledElsewhere: wasHandledElsewhere,
    );
  }

  Future<void> storeWaiting(int count, {bool isEarlierVersion = false}) async {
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
    if (isEarlierVersion) {
      sqlite.sqlite3.open(path)
        ..execute('PRAGMA application_id = 0')
        ..dispose();
    }
  }

  test('ten restarts leave the events that were not started as they are', () async {
    await storeWaiting(130);
    for (int i = 0; i < 10; i++) {
      await run(end: true);
    }

    final List<String> opened = await run(end: false);

    expect(opened, <String>[for (int i = 1; i < 130; i++) '$i'], reason: 'only the first was started too often');
    expect(byStatus()['FAILED'], 1);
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

  test('counts an earlier version gave to a whole batch do not count', () async {
    // It counted every row of a batch at each start, opened or not. 130 waited, and it was ended six times at the first.
    await storeWaiting(130, isEarlierVersion: true);
    sqlite.sqlite3.open(path)
      ..execute("UPDATE cp_inbound_events SET requeue_count = 5, status = 'PROCESSING' WHERE rowid <= 100")
      ..execute("UPDATE cp_inbound_events SET requeue_count = 5 WHERE event_id = 'e129'")
      ..dispose();

    final EventStoreSqlite store = await open();
    expect(await store.requeueInFlight(), 100);
    store.close();
    final sqlite.Database db = sqlite.sqlite3.open(path);
    expect(db.select('SELECT DISTINCT status, requeue_count FROM cp_inbound_events').rows, <Object>[
      <Object>['PENDING', 0],
    ]);
    db.dispose();

    expect((await run(end: false)).toSet(), hasLength(130));
    expect(byStatus()['FAILED'], isNull);
  });

  test('nor does one on an event that only waits', () async {
    await storeWaiting(1, isEarlierVersion: true);
    sqlite.sqlite3.open(path)
      ..execute('UPDATE cp_inbound_events SET requeue_count = 5')
      ..dispose();
    await run(end: true);
    expect(await run(end: false), <String>['0']);
  });

  test('from then on a start counts again', () async {
    await storeWaiting(2, isEarlierVersion: true);
    sqlite.sqlite3.open(path)
      ..execute("UPDATE cp_inbound_events SET requeue_count = 4, status = 'PROCESSING'")
      ..dispose();
    // The first in line is started six times: what the earlier version counted, for having been in its batch, is no start.
    for (int i = 0; i < 6; i++) {
      expect(await run(end: true), <String>['0'], reason: 'round $i');
    }
    expect(await run(end: false), <String>['1']);
    expect(byStatus()['FAILED'], 1);
  });

  test('nothing is cleaned up or opened until a start has taken back what the last run left', () async {
    await storeWaiting(3, isEarlierVersion: true);
    sqlite.sqlite3.open(path)
      ..execute("UPDATE cp_inbound_events SET status = 'PROCESSED' WHERE event_id = 'e0'")
      ..execute(
        "UPDATE cp_inbound_events SET status = 'FAILED', requeue_count = 5, last_error = 'commit-ledger: exceeded requeue cap (5)' WHERE event_id = 'e1'",
      )
      ..execute("CREATE TRIGGER refuse BEFORE UPDATE ON cp_inbound_events BEGIN SELECT RAISE(ABORT, 'refused'); END")
      ..dispose();
    final EventStoreSqlite store = await open();
    final _Codec codec = _Codec(hangs: false);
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
    addTearDown(() {
      pipe.dispose();
      transport.dispose();
      store.close();
    });

    await pipe.start(processInterval: const Duration(milliseconds: 50));
    // A few ticks as well.
    await Future<void>.delayed(const Duration(milliseconds: 180));
    expect(byStatus(), <String, int>{'PROCESSED': 1, 'FAILED': 1, 'PENDING': 1});
    expect(codec.opened, isEmpty);

    sqlite.sqlite3.open(path)
      ..execute('DROP TRIGGER refuse')
      ..dispose();
    await Future<void>.delayed(const Duration(milliseconds: 300));
    expect(codec.opened.toSet(), <String>{'0', '1', '2'}, reason: 'the next tick does it');
    expect(codec.opened, hasLength(3), reason: 'once');
  });

  test('the events taken back from an earlier version are in the number a start reports', () async {
    await storeWaiting(3, isEarlierVersion: true);
    sqlite.sqlite3.open(path)
      ..execute(
        "UPDATE cp_inbound_events SET status = 'FAILED', requeue_count = 5, last_error = 'commit-ledger: exceeded requeue cap (5)' WHERE event_id != 'e2'",
      )
      ..execute("UPDATE cp_inbound_events SET status = 'PROCESSING' WHERE event_id = 'e2'")
      ..dispose();
    final EventStoreSqlite store = await open();
    expect(await store.requeueInFlight(), 3);
    expect(await store.requeueInFlight(), 0);
    store.close();
  });

  for (final (bool isHalt, String? noted) in <(bool, String?)>[
    (true, null),
    (false, null),
    (true, 'refused: decode-rejected: too large'),
  ]) {
    test('a claim that comes back after ${isHalt ? 'a halt for suspend' : 'a shutdown'} is not opened any more'
        '${noted == null ? '' : ', and one that was refused stays so'}', () async {
      final _SlowClaims store = _SlowClaims();
      final _Codec codec = _Codec(hangs: false);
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
      addTearDown(() {
        pipe.dispose();
        transport.dispose();
      });
      await store.storeInbound(
        InboundEntry(
          eventId: 'e0',
          eventName: 'direct_message',
          rawData: '{"text":"0"}',
          senderAddr: 's1',
          timestamp: 1,
          status: InboundEntryStatus.pending,
          lastError: noted,
        ),
      );

      final Future<int> pass = pipe.processQueue();
      await store.claiming.future;
      if (isHalt) {
        pipe.haltForSuspend();
      } else {
        await pipe.shutdown(grace: const Duration(milliseconds: 20));
      }
      store.gate.complete();
      await pass;

      expect(codec.opened, isEmpty);
      final InboundEntry left = store.inbound.single;
      // After a halt it's as if never touched; after a shutdown the store may be closed, and the next start takes it back.
      expect(left.status, isHalt ? InboundEntryStatus.pending : InboundEntryStatus.processing);
      expect(left.attempts, 0);
      if (isHalt) expect(left.lastError, noted ?? 'halted-for-suspend');
    });
  }

  test('started again during a pass: the pass takes nothing new, and what waits is opened once', () async {
    await storeWaiting(3);
    final EventStoreSqlite store = await open();
    final _Codec codec = _Codec(hangs: false)..gate = Completer<void>();
    final InboundPipe pipe = pipeOn(store, codec);
    addTearDown(() {
      pipe.dispose();
      store.close();
    });
    await pipe.start(processInterval: const Duration(milliseconds: 50));
    await codec.entered.future;

    // The store cannot take anything back just then.
    final sqlite.Database file = sqlite.sqlite3.open(path)
      ..execute(
        "CREATE TRIGGER refuse BEFORE UPDATE ON cp_inbound_events WHEN NEW.status = 'PENDING' BEGIN SELECT RAISE(ABORT, 'refused'); END",
      );
    pipe.stop();
    await pipe.start(processInterval: const Duration(milliseconds: 50));
    file
      ..execute('DROP TRIGGER refuse')
      ..dispose();
    codec.gate!.complete();
    await Future<void>.delayed(const Duration(milliseconds: 400));

    expect(codec.opened.where((String text) => text != '0'), <String>['1', '2']);
  });

  test('started again during a pass: the event it is at is not taken back under it', () async {
    await storeWaiting(1);
    final EventStoreSqlite store = await open();
    final _Codec codec = _Codec(hangs: false)..gate = Completer<void>();
    final InboundPipe pipe = pipeOn(store, codec);
    addTearDown(() {
      pipe.dispose();
      store.close();
    });
    await pipe.start(processInterval: const Duration(hours: 1));
    await codec.entered.future;
    pipe.stop();
    await pipe.start(processInterval: const Duration(hours: 1));
    expect(byStatus(), <String, int>{'PROCESSING': 1});
    codec.gate!.complete();
  });

  test('the host is asked before an event counts as started', () async {
    await storeWaiting(1);
    for (int i = 0; i < 7; i++) {
      final EventStoreSqlite store = await open();
      final Completer<void> asked = Completer<void>();
      final InboundPipe pipe = pipeOn(
        store,
        _Codec(hangs: false),
        wasHandledElsewhere: (String _) {
          asked.complete();
          return Completer<bool>().future;
        },
      );
      await pipe.start(processInterval: const Duration(hours: 1));
      await asked.future;
      store.close();
      pipe.dispose();
    }
    expect(await run(end: false), <String>['0']);
  });

  test('after a shutdown that did not wait, nothing is opened', () async {
    final _SlowSeqno store = _SlowSeqno();
    await store.storeInbound(
      const InboundEntry(
        eventId: 'e0',
        eventName: 'direct_message',
        rawData: '{"text":"0"}',
        senderAddr: 's1',
        timestamp: 1,
        seqno: 1,
        status: InboundEntryStatus.pending,
      ),
    );
    final _Codec codec = _Codec(hangs: false);
    final InboundPipe pipe = pipeOn(store, codec);
    addTearDown(pipe.dispose);
    final Future<int> pass = pipe.processQueue();
    await store.reading.future;
    await pipe.shutdown(grace: const Duration(milliseconds: 20));
    store.gate.complete();
    await pass;
    expect(codec.opened, isEmpty);
  });

  test('an event that is started and never committed still reaches the cap', () async {
    await storeWaiting(1);
    for (int i = 0; i < 6; i++) {
      await run(end: true);
    }

    expect(await run(end: false), isEmpty);
    expect(byStatus(), <String, int>{'FAILED': 1});
  });

  group('an event that cannot be claimed', () {
    late EventStoreSqlite store;
    late List<String> received;
    late List<String> log;

    /// Has the file itself refuse to claim [eventId], or none.
    void refuse(String? eventId) => sqlite.sqlite3.open(path)
      ..execute('DROP TRIGGER IF EXISTS refuse')
      ..execute(
        "CREATE TRIGGER refuse BEFORE UPDATE ON cp_inbound_events WHEN NEW.event_id = '$eventId' AND NEW.status = 'PROCESSING' "
        "BEGIN SELECT RAISE(ABORT, 'refused'); END",
      )
      ..dispose();

    Future<InboundPipe> build(int waiting) async {
      await storeWaiting(waiting);
      store = await open();
      received = <String>[];
      log = <String>[];
      final CodecRegistry codecs = CodecRegistry()..register(TestEventTypes.directMessage, _Codec(hangs: false));
      final MockInboundTransport transport = MockInboundTransport();
      final Dispatcher dispatcher = Dispatcher();
      dispatcher.subscribe(EventChannel.message).listen((Envelope e) => received.add(e.id));
      final InboundPipe pipe = InboundPipe(
        transport: transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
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
        handOverGrace: Duration.zero,
        onLog: (LogLevel _, String message) => log.add(message),
      );
      addTearDown(() {
        pipe.dispose();
        transport.dispose();
        store.close();
      });
      return pipe;
    }

    test('leaves the ones before it settled, and is tried again with the rest', () async {
      final InboundPipe pipe = await build(4);
      refuse('e2');
      expect(await pipe.processQueue(), 2);
      await Future<void>.delayed(Duration.zero);
      expect(received, <String>['e0', 'e1']);
      expect(byStatus(), <String, int>{'PROCESSING': 2, 'PENDING': 2});

      refuse(null);
      await pipe.processQueue();
      await Future<void>.delayed(Duration.zero);
      expect(received, <String>['e0', 'e1', 'e2', 'e3']);
      expect(byStatus(), <String, int>{'PROCESSING': 2}, reason: 'the pass has swept the first two');
    });

    test('is not tried over and over within one tick, also when a whole batch waits', () async {
      final InboundPipe pipe = await build(150);
      refuse('e0');
      await pipe.start(processInterval: const Duration(milliseconds: 100));
      await Future<void>.delayed(const Duration(milliseconds: 450));
      expect(log.where((String line) => line.contains('cannot be claimed')), hasLength(inInclusiveRange(1, 6)));
      refuse(null);
      // However long this machine takes over them. What is still missing after ten seconds doesn't come any more.
      for (final Stopwatch watch = Stopwatch()..start(); received.length < 150 && watch.elapsed < const Duration(seconds: 10);) {
        await Future<void>.delayed(const Duration(milliseconds: 5));
      }
      // One handed over twice would show now.
      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(received, hasLength(150), reason: 'the next tick takes it up');
    });
  });
}

/// A store that takes its time to claim.
class _SlowClaims extends InMemoryEventStore {
  final Completer<void> claiming = Completer<void>();
  final Completer<void> gate = Completer<void>();

  @override
  Future<bool> markProcessing(String eventId) async {
    final bool isClaimed = await super.markProcessing(eventId);
    claiming.complete();
    await gate.future;
    return isClaimed;
  }
}

/// A store that takes its time to read a sequence number.
class _SlowSeqno extends InMemoryEventStore {
  final Completer<void> reading = Completer<void>();
  final Completer<void> gate = Completer<void>();

  @override
  Future<int> getLastInboundSeqno(String senderAddr) async {
    reading.complete();
    await gate.future;
    return super.getLastInboundSeqno(senderAddr);
  }
}

class _Codec implements EventCodec {
  _Codec({required this.hangs});

  final bool hangs;
  final Completer<void> entered = Completer<void>();

  /// What each decode waits for.
  Completer<void>? gate;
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
    if (gate case final Completer<void> gate) {
      if (!entered.isCompleted) entered.complete();
      await gate.future;
    }
    return payload;
  }
}
