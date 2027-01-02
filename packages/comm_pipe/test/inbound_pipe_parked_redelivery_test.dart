import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:fake_async/fake_async.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-3856 — an envelope the host was handed and could not handle before it
/// stopped (an account switch) is parked with its DECODED payload and handed
/// over again in a later session from that payload, never through the codec.
///
/// Before it, such an envelope was either handled against the next account or
/// dropped; a dropped one's row was requeued and re-decoded, and a ratchet that
/// had moved past it raised a duplicate the pipe quarantined without a trace.
void main() {
  late Directory tempDir;
  late String dbPath;

  setUp(() async {
    tempDir = await Directory.systemTemp.createTemp('comm_pipe_parked_redelivery_test_');
    dbPath = '${tempDir.path}/event_store.sqlite';
  });

  tearDown(() async {
    if (await tempDir.exists()) {
      await tempDir.delete(recursive: true);
    }
  });

  /// One session: a store opened on [dbPath], a pipe over it, a subscriber
  /// that records every envelope it is handed and (optionally) confirms it.
  Future<_Session> openSession(
    EventCodec codec, {
    bool durable = false,
    bool confirm = false,
    bool listen = true,
    bool start = true,
    void Function(QuarantinedInboundEvent)? onQuarantined,
    Future<void> Function(QuarantinedInboundEvent)? beforeQuarantine,
    InboundPipeLog? onLog,
    Clock? storeClock,
  }) async {
    final EventStoreSqlite store = await EventStoreSqlite.open(
      dbPath: dbPath,
      clock: storeClock ?? SystemClock(),
      registry: kTestEventTypeRegistry,
    );
    final MockInboundTransport transport = MockInboundTransport();
    final Dispatcher dispatcher = Dispatcher();
    final CodecRegistry codecs = CodecRegistry()..register(TestEventTypes.directMessage, codec);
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
      awaitInboundCommit: (EventType type) => durable,
      isDurableContent: (EventType type) => true,
      onQuarantined: onQuarantined,
      beforeQuarantine: beforeQuarantine,
      onLog: onLog,
    );
    final _Session session = _Session(store, transport, pipe);
    if (listen) session.listen(confirm: confirm);
    if (start) await pipe.start(processInterval: const Duration(hours: 1));
    return session;
  }

  Future<void> settle() => Future<void>.delayed(const Duration(milliseconds: 50));

  int parkedRows() {
    final sqlite.Database db = sqlite.sqlite3.open(dbPath);
    try {
      return db.select('SELECT COUNT(*) AS n FROM cp_inbound_parked').first['n'] as int;
    } finally {
      db.dispose();
    }
  }

  int inboundRows() {
    final sqlite.Database db = sqlite.sqlite3.open(dbPath);
    try {
      return db.select('SELECT COUNT(*) AS n FROM cp_inbound_events').first['n'] as int;
    } finally {
      db.dispose();
    }
  }

  /// Session 1: [ids] arrive, are decoded and dispatched; the host handles
  /// none and parks them all before it stops.
  Future<List<Envelope>> receiveAndPark({required bool durable, List<String> ids = const <String>['e1', 'e2']}) async {
    final _CountingCodec codec = _CountingCodec();
    final _Session first = await openSession(codec, durable: durable);
    for (final String id in ids) {
      first.transport.emit(
        RawInboundEvent(
          id: id,
          name: 'direct_message',
          data: '{"text":"$id","nested":{"n":1}}',
          senderAddr: 'peer::dev',
          timestamp: 1000,
          cleartextChatId: 'chat-$id',
        ),
      );
    }
    await settle();
    while (first.received.length < ids.length) {
      if (await first.pipe.processQueue() == 0) break;
      await settle();
    }
    expect(first.received.map((Envelope e) => e.id), ids);
    expect(codec.calls, ids.length);

    expect(await first.pipe.parkDecoded(first.received), ids.length);
    expect(parkedRows(), ids.length);
    expect(inboundRows(), 0, reason: 'the consumed ciphertext must not stay where requeueInFlight would re-decode it');
    await first.close();
    return first.received;
  }

  for (final bool durable in <bool>[true, false]) {
    test('a parked envelope is handed over again after a restart, identical and without the codec (durable: $durable)', () async {
      final List<Envelope> original = await receiveAndPark(durable: durable);

      final _ThrowingCodec codec = _ThrowingCodec();
      final _Session second = await openSession(codec, durable: durable);
      await second.pipe.processQueue();
      await settle();

      expect(codec.calls, 0, reason: 'a parked payload is never fed back to a codec');
      expect(second.received.map((Envelope e) => e.id), <String>['e1', 'e2']);
      for (int i = 0; i < original.length; i++) {
        final Envelope before = original[i];
        final Envelope after = second.received[i];
        expect(jsonEncode(after.payload), jsonEncode(before.payload));
        expect(after.type, before.type);
        expect(after.sender, before.sender);
        expect(after.timestamp, before.timestamp);
        expect(after.awaitsDurableCommit, before.awaitsDurableCommit);
      }

      // The same event redelivered by the server is dropped at ingest.
      second.transport.emit(
        const RawInboundEvent(id: 'e1', name: 'direct_message', data: '{"text":"e1"}', senderAddr: 'peer::dev', timestamp: 1000),
      );
      await settle();
      await second.pipe.processQueue();
      await settle();
      expect(codec.calls, 0);
      expect(second.received.map((Envelope e) => e.id), <String>['e1', 'e2'], reason: 'handed over once per session');
      await second.close();
    });
  }

  test('a confirmed parked envelope is gone; an unconfirmed durable one comes back next session', () async {
    await receiveAndPark(durable: true);

    // Session 2 confirms e1 only.
    final _ThrowingCodec codec = _ThrowingCodec();
    final _Session second = await openSession(codec, durable: true);
    await second.pipe.processQueue();
    await settle();
    await second.pipe.confirmCommitted('e1');
    await second.close();
    expect(parkedRows(), 1);

    final _Session third = await openSession(codec, durable: true, confirm: true);
    await third.pipe.processQueue();
    await waitUntil(() => third.received.any((Envelope e) => e.id == 'e2'));
    expect(third.received.map((Envelope e) => e.id), <String>['e2']);
    await settle();
    expect(parkedRows(), 0);
    expect(codec.calls, 0);
    await third.close();
  });

  test('a non-durable parked envelope is swept one pass after it is handed over', () async {
    await receiveAndPark(durable: false);

    final _Session second = await openSession(_ThrowingCodec());
    await settle(); // start's own pass hands them over
    expect(second.received, hasLength(2));
    expect(parkedRows(), 2, reason: 'kept for one pass, the grace every non-durable event gets');
    await second.pipe.processQueue();
    expect(parkedRows(), 0);
    await second.close();
  });

  test('one that is given back before that pass is not swept', () async {
    await receiveAndPark(durable: false, ids: const <String>['e1']);
    final _Session second = await openSession(_ThrowingCodec());
    await settle();
    second.pipe.stop();
    expect(await second.pipe.parkDecoded(second.received), 1);
    await second.pipe.start(processInterval: const Duration(hours: 1));
    await second.pipe.processQueue();
    await waitUntil(() => second.received.length >= 2);
    await pumpEventQueue();
    expect(second.received.map((Envelope e) => (e.id, e.payload['text'])), <(String, String)>[('e1', 'e1'), ('e1', 'e1')]);
    await second.close();
  });

  test('it is swept as well when the pipe is started again in between, and not handed over twice', () async {
    await receiveAndPark(durable: false, ids: const <String>['e1']);
    final _Session second = await openSession(_ThrowingCodec());
    await second.pipe.processQueue();
    await second.pipe.start(processInterval: const Duration(hours: 1));
    await second.pipe.processQueue();
    await settle();
    expect(second.received.map((Envelope e) => e.id), <String>['e1']);
    expect(parkedRows(), 0);
    await second.close();
  });

  test('counts an earlier version gave to every parked envelope at each start do not count, once', () async {
    const List<String> ids = <String>['e1', 'e2', 'e3', 'e4'];
    await receiveAndPark(durable: true, ids: ids);
    // A file of that version, or of one that has set only the counts of the rows to zero.
    for (final int mark in <int>[0, 1]) {
      sqlite.sqlite3.open(dbPath)
        ..execute('UPDATE cp_inbound_parked SET redeliveries = 5')
        ..execute('PRAGMA application_id = $mark')
        ..dispose();
      final List<QuarantinedInboundEvent> holes = <QuarantinedInboundEvent>[];
      final _Session next = await openSession(_ThrowingCodec(), durable: true, onQuarantined: holes.add);
      await next.pipe.processQueue();
      await settle();
      expect(next.received.map((Envelope e) => e.id), ids);
      expect(holes, isEmpty);
      await next.close();
    }

    // Its own counts stay from then on.
    final sqlite.Database db = sqlite.sqlite3.open(dbPath);
    List<Object?> counts() => <Object?>[
      for (final sqlite.Row row in db.select('SELECT redeliveries FROM cp_inbound_parked ORDER BY park_seq')) row.columnAt(0),
    ];
    expect(counts(), <int>[1, 0, 0, 0]);
    final _Session last = await openSession(_ThrowingCodec(), durable: true);
    await last.pipe.processQueue();
    await settle();
    await last.close();
    expect(counts(), <int>[2, 0, 0, 0]);
    db.dispose();
  });

  test('what the host gives back while a pass looks through the parked ones comes with the next pass', () async {
    final _LateClock clock = _LateClock();
    final _Session session = await openSession(_CountingCodec(), durable: true, storeClock: clock);
    session.transport.emit(
      const RawInboundEvent(id: 'e1', name: 'direct_message', data: '{"text":"e1"}', senderAddr: 'peer::dev', timestamp: 1000),
    );
    await settle();
    await session.pipe.processQueue();
    await settle();
    final Envelope envelope = session.received.single;
    // The write waits for the time, and the pass is over first.
    clock.gate = Completer<void>();
    final Future<int> parking = session.pipe.parkDecoded(<Envelope>[envelope]);
    await session.pipe.processQueue();
    clock.gate!.complete();
    clock.gate = null;
    expect(await parking, 1);
    await session.pipe.processQueue();
    await waitUntil(() => session.received.length >= 2);
    await pumpEventQueue();
    expect(session.received, hasLength(2));
    await session.close();
  });

  test('a parked envelope with no subscriber yet stays parked', () async {
    await receiveAndPark(durable: true);

    final EventStoreSqlite store = await EventStoreSqlite.open(dbPath: dbPath, clock: SystemClock(), registry: kTestEventTypeRegistry);
    final CodecRegistry codecs = CodecRegistry()..register(TestEventTypes.directMessage, _ThrowingCodec());
    final InboundPipe pipe = InboundPipe(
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
    );
    await pipe.start(processInterval: const Duration(hours: 1));
    await pipe.processQueue();
    expect(parkedRows(), 2);
    final List<ParkedInboundEntry> parked = await store.getParkedInbound();
    expect(parked.map((ParkedInboundEntry e) => e.redeliveries), <int>[0, 0], reason: 'nothing was handed over, so nothing is counted');
    pipe.dispose();
    store.close();
  });

  test('a parked envelope whose commit fails surfaces its hole in its chat and is gone', () async {
    await receiveAndPark(durable: true);
    final List<QuarantinedInboundEvent> holes = <QuarantinedInboundEvent>[];
    final List<String> persisted = <String>[];
    final _Session second = await openSession(
      _ThrowingCodec(),
      durable: true,
      onQuarantined: holes.add,
      beforeQuarantine: (QuarantinedInboundEvent hole) async => persisted.add(hole.eventId),
    );
    await second.pipe.processQueue();
    await waitUntil(() => second.received.length >= 2);
    await pumpEventQueue();
    expect(second.received.map((Envelope e) => e.id), <String>['e1', 'e2']);

    await second.pipe.confirmFailed('e1', 'disk full');

    expect(persisted, <String>['e1'], reason: 'the hole is persisted before it is announced, as for an inbound row');
    expect(holes.single.eventId, 'e1');
    expect(holes.single.senderAddr, 'peer::dev');
    expect(holes.single.cleartextChatId, 'chat-e1', reason: 'the inbound row\'s `into` id is kept through parking');
    expect(holes.single.reason, 'downstream: disk full');
    await second.close();

    final _Session third = await openSession(_ThrowingCodec(), durable: true, onQuarantined: holes.add);
    await third.pipe.processQueue();
    await waitUntil(() => third.received.any((Envelope e) => e.id == 'e2'));
    await pumpEventQueue();
    expect(third.received.map((Envelope e) => e.id), <String>['e2'], reason: 'e2 still waits for its commit');
    expect(holes, hasLength(1));
    expect(parkedRows(), 1);
    await third.close();
  });

  test('a parked hole the host could not persist keeps the entry for the next session', () async {
    await receiveAndPark(durable: true);
    final List<QuarantinedInboundEvent> holes = <QuarantinedInboundEvent>[];
    final _Session second = await openSession(
      _ThrowingCodec(),
      durable: true,
      onQuarantined: holes.add,
      beforeQuarantine: (QuarantinedInboundEvent hole) async => throw StateError('db closed'),
    );
    await second.pipe.processQueue();
    await settle();
    await second.pipe.confirmFailed('e1', 'disk full');
    expect(holes, isEmpty);
    expect(parkedRows(), 2);
    await second.close();
  });

  test('more parked envelopes than one page are all handed over in one session, unconfirmed ones included', () async {
    final List<String> ids = <String>[for (int i = 0; i < 150; i++) 'e$i'];
    await receiveAndPark(durable: true, ids: ids);

    final _Session second = await openSession(_ThrowingCodec(), durable: true);
    await second.pipe.processQueue();
    await settle();
    await second.pipe.processQueue();
    await waitUntil(() => second.received.length >= ids.length);
    await pumpEventQueue();
    expect(second.received.map((Envelope e) => e.id), ids, reason: 'the 100 still awaiting their commit must not hide the rest');
    await second.close();
  });

  test('a parked envelope with no subscriber does not keep every tick busy, and a subscriber wakes it', () async {
    await receiveAndPark(durable: true);
    int noSubscriber = 0;
    final _Session second = await openSession(
      _ThrowingCodec(),
      durable: true,
      listen: false,
      start: false,
      onLog: (LogLevel level, String message) {
        if (message.startsWith('parked inbound event has no subscriber yet')) noSubscriber++;
      },
    );
    addTearDown(second.close);
    fakeAsync((FakeAsync async) {
      const Duration tick = Duration(milliseconds: 10);
      unawaited(second.pipe.start(processInterval: tick));
      async.elapse(tick * 20);
      expect(noSubscriber, lessThanOrEqualTo(4), reason: 'idle ticks do not keep looking for a subscriber');
      expect(second.received, isEmpty);

      second.listen();
      async.elapse(tick);
      expect(second.received.map((Envelope e) => e.id), <String>['e1', 'e2'], reason: 'a new subscription wakes the next tick');
    });
  });

  test('only the oldest parked envelope is counted, and at the cap its hole is shown', () async {
    await receiveAndPark(durable: true);
    final List<QuarantinedInboundEvent> holes = <QuarantinedInboundEvent>[];
    for (int session = 0; session < InboundPipe.kMaxParkedRedeliveries; session++) {
      final _Session next = await openSession(_ThrowingCodec(), durable: true, onQuarantined: holes.add);
      await next.pipe.processQueue();
      await waitUntil(() => next.received.length >= 2);
      await pumpEventQueue();
      expect(next.received, hasLength(2), reason: 'session $session');
      await next.close();
    }
    expect(holes, isEmpty);

    final _Session lastTry = await openSession(_ThrowingCodec(), durable: true, onQuarantined: holes.add);
    await lastTry.pipe.processQueue();
    await waitUntil(() => lastTry.received.length >= 2);
    await pumpEventQueue();
    expect(lastTry.received, hasLength(2));
    expect(holes, hasLength(1), reason: 'before it comes once more');
    await lastTry.close();

    final _Session last = await openSession(_ThrowingCodec(), durable: true, onQuarantined: holes.add);
    await last.pipe.processQueue();
    await settle();
    expect(holes.map((QuarantinedInboundEvent e) => (e.eventId, e.cleartextChatId)), <(String, String?)>[('e1', 'chat-e1')]);
    expect(last.received.map((Envelope e) => e.id), <String>['e2']);
    await last.pipe.processQueue();
    expect(holes, hasLength(1), reason: 'shown once');
    await last.close();
  });

  test('a parked envelope nothing confirms is dropped at the cap without a hole', () async {
    await receiveAndPark(durable: false, ids: const <String>['e1']);
    final List<QuarantinedInboundEvent> holes = <QuarantinedInboundEvent>[];
    for (int session = 0; session <= InboundPipe.kMaxParkedRedeliveries; session++) {
      // Ended before the pass that would sweep it.
      final _Session next = await openSession(_ThrowingCodec(), onQuarantined: holes.add);
      await settle();
      if (parkedRows() == 1 && next.received.isEmpty) await next.pipe.processQueue();
      await next.close();
      if (parkedRows() == 0) break;
    }
    expect(parkedRows(), 0);
    expect(holes, isEmpty);
  });
}

class _Session {
  final EventStoreSqlite store;
  final MockInboundTransport transport;
  final InboundPipe pipe;
  final List<Envelope> received = <Envelope>[];

  _Session(this.store, this.transport, this.pipe);

  void listen({bool confirm = false}) {
    pipe.subscribe(EventChannel.message).listen((Envelope envelope) {
      received.add(envelope);
      if (confirm && envelope.awaitsDurableCommit) {
        unawaited(pipe.confirmCommitted(envelope.id));
      }
    });
  }

  Future<void> close() async {
    pipe.stop();
    pipe.dispose();
    transport.dispose();
    await Future<void>.delayed(Duration.zero);
    store.close();
  }
}

class _CountingCodec implements EventCodec {
  int calls = 0;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => jsonEncode(payload);

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    calls++;
    return jsonDecode(encodedPayload) as Map<String, dynamic>;
  }
}

/// Stands in for a ratchet that has moved past the event: any decode fails.
class _ThrowingCodec implements EventCodec {
  int calls = 0;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => jsonEncode(payload);

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    calls++;
    throw const CodecDecryptFailure(retryClass: InboundRetryClass.duplicate, reason: 'message key already consumed');
  }
}

class _LateClock implements Clock {
  Completer<void>? gate;

  @override
  Future<DateTime> now() async {
    await gate?.future;
    return DateTime.now();
  }
}
