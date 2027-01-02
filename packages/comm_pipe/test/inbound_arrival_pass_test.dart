import 'dart:async';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';
import 'own_time.dart';

/// AM-5355 — what arrives is handled at once, not at the next tick. In most of these tests the tick is an hour away.
void main() {
  const Duration never = Duration(hours: 1);
  late _CountingStore store;
  late _Transport transport;
  late List<String> received;
  late List<InboundPipe> pipes;
  late _JumpingClock clock;
  void Function(Envelope)? handedOver;

  setUp(() {
    store = _CountingStore();
    transport = _Transport();
    received = <String>[];
    pipes = <InboundPipe>[];
    clock = _JumpingClock();
    handedOver = null;
  });

  tearDown(() {
    for (final InboundPipe pipe in pipes) {
      pipe.dispose();
    }
    transport.dispose();
  });

  InboundPipe build({
    EventStore? on,
    FetchInboundTransport? fetch,
    Future<void Function()?> Function()? lease,
    Duration gap = const Duration(milliseconds: 120),
    Duration grace = const Duration(seconds: 1),
    bool Function(EventType)? awaitInboundCommit,
    void Function(QuarantinedInboundEvent)? onQuarantined,
    Duration drainBudget = const Duration(seconds: 3),
    Duration? perEvent,
    bool isOnOwnTime = true,
  }) {
    final Dispatcher dispatcher = Dispatcher();
    dispatcher.subscribe(EventChannel.message).listen((Envelope e) {
      received.add(e.id);
      handedOver?.call(e);
    });
    final CodecRegistry codecs = CodecRegistry();
    final InboundPipe pipe = InboundPipe(
      transport: transport,
      store: on ?? store,
      codecs: codecs,
      dispatcher: dispatcher,
      ackOutbound: OutboundPipe(
        store: on ?? store,
        transport: MockOutboundTransport(),
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: clock,
        registry: kTestEventTypeRegistry,
      ),
      clock: clock,
      registry: kTestEventTypeRegistry,
      fetchTransport: fetch,
      acquireDecodeLease: lease,
      awaitInboundCommit: awaitInboundCommit,
      onQuarantined: onQuarantined,
      drainBudget: drainBudget,
      arrivalGap: gap,
      handOverGrace: grace,
      uptime: isOnOwnTime ? OwnStopwatch() : null,
      // Opening an event takes this long.
      beforeDecode: perEvent == null ? null : (String _) => Future<bool>.delayed(perEvent, () => false),
    );
    pipes.add(pipe);
    return pipe;
  }

  RawInboundEvent event(String id, {int at = 1000, int? seqno}) =>
      RawInboundEvent(id: id, name: 'direct_message', data: '{"text":"$id"}', senderAddr: 's1', timestamp: at, seqno: seqno);

  Future<void> wait(int ms) => Future<void>.delayed(Duration(milliseconds: ms));

  /// Started, its own backlog done, and the gap after it over.
  Future<InboundPipe> started({Duration tick = never, InboundPipe? pipe}) async {
    final InboundPipe it = pipe ?? build();
    await it.start(processInterval: tick);
    await wait(200);
    return it;
  }

  testOnOwnTime('an event that arrives after two idle ticks is handed over before the next tick', () async {
    await started(tick: const Duration(milliseconds: 100));
    transport.emit(event('e1'));
    await wait(60);
    expect(received, <String>['e1']);
  });

  testOnOwnTime('many at once: the first starts at once, the rest goes together', () async {
    await started();
    final int before = store.passes;
    for (int i = 0; i < 60; i++) {
      transport.emit(event('e$i', at: 1000 + i));
      await wait(10);
    }
    await wait(200);
    expect(received, <String>[for (int i = 0; i < 60; i++) 'e$i']);
    // 600 ms and more of arrivals, one pass each 120 ms and the first; never one for each event.
    expect(store.passes - before, lessThanOrEqualTo(12));
  });

  testOnOwnTime('who is online or typing waits for the tick, and goes along with a message', () async {
    await started();
    final int before = store.passes;
    const RawInboundEvent online = RawInboundEvent(id: 'p1', name: 'user_online', data: '{}', senderAddr: 's2', timestamp: 900);
    transport.emit(online);
    await wait(200);
    expect(store.passes, before);
    transport.emit(event('e1'));
    await wait(60);
    expect(received, <String>['e1']);
    expect(store.inbound.map((InboundEntry e) => e.status), everyElement(isNot(InboundEntryStatus.pending)));
  });

  testOnOwnTime('a later one that is stored first waits for the one before it', () async {
    final Completer<void> slow = store.holdStoring['e1'] = Completer<void>();
    await started();
    transport.emit(event('e1'));
    transport.emit(event('e2', at: 1001));
    await wait(200);
    expect(store.inbound.map((InboundEntry e) => e.eventId), <String>['e2']);
    expect(received, isEmpty);
    slow.complete();
    await wait(60);
    expect(received, <String>['e1', 'e2']);
  });

  testOnOwnTime('one that is never stored holds up the others until the tick only', () async {
    store.holdStoring['stuck'] = Completer<void>();
    await started(tick: const Duration(milliseconds: 400));
    transport.emit(event('stuck'));
    transport.emit(event('e2', at: 1001));
    await wait(700);
    expect(received, <String>['e2']);
  });

  testOnOwnTime('what arrives during a pass gets its own pass after it', () async {
    await started();
    final Completer<void> slow = store.holdNextClaim = Completer<void>();
    transport.emit(event('e1'));
    await wait(40);
    transport.emit(event('e2', at: 1001));
    await wait(40);
    expect(received, isEmpty);
    slow.complete();
    await wait(200);
    expect(received, <String>['e1', 'e2']);
  });

  group('a handed-over row that nobody confirms', () {
    testOnOwnTime('is never deleted by a pass that an arrival started', () async {
      await started(
        pipe: build(grace: Duration.zero, gap: Duration.zero),
      );
      for (int i = 0; i < 5; i++) {
        transport.emit(event('e$i', at: 1000 + i));
        await wait(30);
      }
      expect(received, hasLength(5));
      expect(store.inbound, hasLength(5));
    });

    for (final Duration jump in const <Duration>[Duration.zero, Duration(hours: 1), Duration(hours: -1)]) {
      testOnOwnTime('stays for its time while others arrive, then goes with a tick (the clock jumps by ${jump.inHours} h)', () async {
        await started(
          tick: const Duration(milliseconds: 100),
          pipe: build(grace: const Duration(milliseconds: 500)),
        );
        transport.emit(event('e1'));
        await wait(60);
        expect(received, <String>['e1']);
        // The 300 ms tick starts the grace period for e1.
        await wait(50);
        clock.jumped = jump;
        transport.emit(event('e2', at: 1001));
        await wait(100);
        expect(store.inbound.map((InboundEntry e) => e.eventId), <String>['e1', 'e2']);
        await wait(700);
        transport.emit(event('e3', at: 1002));
        await wait(250);
        expect(store.inbound.map((InboundEntry e) => e.eventId), <String>['e3']);
      });
    }

    testOnOwnTime('from before the start goes as soon as its time is over', () async {
      for (int i = 0; i < 5; i++) {
        await store.storeInbound(
          InboundEntry(eventId: 'old$i', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: i),
        );
      }
      await started(
        tick: const Duration(milliseconds: 100),
        pipe: build(grace: const Duration(milliseconds: 500)),
      );
      expect(received, hasLength(5));
      expect(store.inbound, hasLength(5));
      await wait(800);
      expect(store.inbound, isEmpty);
    });

    test('goes by the clock the pipe has itself too', () async {
      final InboundPipe pipe = build(grace: const Duration(milliseconds: 1), isOnOwnTime: false);
      await store.storeInbound(
        const InboundEntry(eventId: 'old', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1),
      );
      await pipe.start(processInterval: const Duration(milliseconds: 5));
      while (store.inbound.isNotEmpty) {
        await wait(5);
      }
      expect(received, <String>['old']);
    });

    testOnOwnTime('stays while nothing else arrives, far beyond its time, until the pass every thirty ticks', () async {
      await started(
        tick: const Duration(milliseconds: 50),
        pipe: build(grace: const Duration(milliseconds: 100)),
      );
      transport.emit(event('e1'));
      await wait(900);
      expect(store.inbound.map((InboundEntry e) => e.eventId), <String>['e1']);
      await wait(1500);
      expect(store.inbound, isEmpty);
    });

    testOnOwnTime('is not lost when the process ends after four seconds and its handler needs five', () async {
      final InboundPipe pipe = await started(
        tick: const Duration(seconds: 1),
        pipe: build(gap: const Duration(milliseconds: 250)),
      );
      transport.emit(event('e1'));
      await wait(4000);
      expect(received, <String>['e1']);
      pipe.stop();
      await started();
      expect(received, <String>['e1', 'e1']);
    });

    testOnOwnTime('stays after a single pass without ticks, as in the background, until the next start hands it over again', () async {
      final InboundPipe background = build();
      await store.storeInbound(
        const InboundEntry(eventId: 'e1', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000),
      );
      await background.processQueue();
      await background.processQueue();
      expect(store.inbound, hasLength(1));
      await started();
      expect(received, <String>['e1', 'e1']);
    });

    testOnOwnTime('is handed over again after a restart, and then has its whole time again', () async {
      final InboundPipe pipe = await started();
      transport.emit(event('e1'));
      await wait(60);
      pipe.stop();
      await pipe.start(processInterval: const Duration(milliseconds: 20));
      await wait(300);
      expect(received, <String>['e1', 'e1']);
      expect(store.inbound, hasLength(1));
    });
  });

  group('in the SQLite store', () {
    late Directory dir;
    late EventStoreSqlite file;
    setUp(() async {
      dir = await Directory.systemTemp.createTemp('comm_pipe_arrival_');
      file = await EventStoreSqlite.open(dbPath: '${dir.path}/s', clock: clock, registry: kTestEventTypeRegistry);
    });
    tearDown(() async {
      for (final InboundPipe pipe in pipes) {
        pipe.dispose();
      }
      pipes.clear();
      file.close();
      await dir.delete(recursive: true);
    });

    // The app ticks once a second, and the grace is a second: these are openings of 3 and of 10 s.
    for (final (int second, int open) in const <(int, int)>[(300, 3), (100, 10)]) {
      testOnOwnTime('what waited at the start is handed over once, however often the app is opened for $open s', () async {
        for (int i = 0; i < 50; i++) {
          await file.storeInboundRecordingProcessed(
            InboundEntry(eventId: 'e$i', eventName: 'direct_message', rawData: '{"text":"x"}', senderAddr: 's1', timestamp: i),
          );
        }
        final InboundPipe pipe = build(
          on: file,
          grace: Duration(milliseconds: second),
          perEvent: const Duration(milliseconds: 1),
        );
        for (int n = 0; n < 7; n++) {
          await pipe.start(processInterval: Duration(milliseconds: second));
          await wait(open * second);
          pipe.haltForSuspend();
          await pipe.drainForSuspend();
          pipe.stop();
        }
        expect(received, hasLength(50));
        for (int i = 0; i < 50; i++) {
          expect(await file.getInboundById('e$i'), isNull);
        }
      });
    }

    testOnOwnTime('a parked one that nothing confirms has its time as well, and comes again only when it is given back', () async {
      await file.parkDecodedInbound(<ParkedInboundEntry>[
        const ParkedInboundEntry(
          eventId: 'p1',
          eventName: 'direct_message',
          senderAddr: 's1',
          timestamp: 1,
          payload: <String, dynamic>{'text': 'p1'},
          awaitsDurableCommit: false,
          origin: ParkedInboundOrigin.host,
        ),
      ]);
      final InboundPipe pipe = build(on: file, gap: const Duration(milliseconds: 20), grace: const Duration(milliseconds: 600));
      Envelope? parked;
      handedOver = (Envelope e) => parked ??= e;
      await pipe.start(processInterval: const Duration(milliseconds: 100));
      int sent = 0;
      Future<void> others(int count) async {
        for (int i = 0; i < count; i++) {
          transport.emit(event('e${sent++}'));
          await wait(50);
        }
      }

      await others(6);
      expect(received.where((String id) => id == 'p1'), hasLength(1));
      expect(await file.getParkedInboundById('p1'), isNotNull);
      await pipe.parkDecoded(<Envelope>[parked!]);
      await others(6);
      expect(received.where((String id) => id == 'p1'), hasLength(2));
      expect(await file.getParkedInboundById('p1'), isNotNull);
      await others(20);
      expect(received.where((String id) => id == 'p1'), hasLength(2));
      expect(await file.getParkedInboundById('p1'), isNull);
    });

    testOnOwnTime('a parked one that cannot be read is tried again by the tick only, however many arrive', () async {
      await file.parkDecodedInbound(<ParkedInboundEntry>[
        const ParkedInboundEntry(
          eventId: 'p1',
          eventName: 'direct_message',
          senderAddr: 's1',
          timestamp: 1,
          payload: <String, dynamic>{'text': 'p1'},
          awaitsDurableCommit: true,
          origin: ParkedInboundOrigin.host,
        ),
      ]);
      void write(String sql) => sqlite.sqlite3.open('${dir.path}/s')
        ..execute(sql)
        ..dispose();
      write("UPDATE cp_inbound_parked SET parked_at = 'x'");
      await started(
        tick: const Duration(milliseconds: 700),
        pipe: build(on: file, gap: Duration.zero, awaitInboundCommit: (_) => true),
      );
      for (int i = 0; i < 20; i++) {
        transport.emit(event('e$i', at: 1000 + i));
        await wait(20);
      }
      expect(received, isEmpty, reason: 'three failed tries would let the newer ones go first');
      write('UPDATE cp_inbound_parked SET parked_at = 1');
      await wait(1000);
      expect(received.first, 'p1');
      expect(received, hasLength(21));
    });

    testOnOwnTime('one that nothing confirms and the host failed with is told once and does not come again', () async {
      final List<String> holes = <String>[];
      final InboundPipe pipe = await started(
        pipe: build(on: file, onQuarantined: (QuarantinedInboundEvent hole) => holes.add(hole.eventId)),
      );
      transport.emit(event('e1'));
      await wait(60);
      expect((await file.getInboundById('e1'))!.status, InboundEntryStatus.processing);
      await pipe.confirmFailed('e1', 'disk full');
      await pipe.confirmFailed('e1', 'disk full');
      expect((await file.getInboundById('e1'))!.status, InboundEntryStatus.failed);
      pipe.stop();
      await started(pipe: pipe);
      expect(holes, <String>['e1']);
      expect(received, <String>['e1']);
    });
  });

  testOnOwnTime('one the host has to confirm goes on the confirmation only', () async {
    final InboundPipe pipe = await started(
      tick: const Duration(milliseconds: 20),
      pipe: build(grace: Duration.zero, awaitInboundCommit: (_) => true),
    );
    transport.emit(event('e1'));
    await wait(200);
    expect(received, <String>['e1']);
    expect(store.inbound.single.status, InboundEntryStatus.processing);
    await pipe.confirmCommitted('e1');
    expect(store.inbound, isEmpty);
  });

  testOnOwnTime('while a pass hangs, the ticks line none up behind it', () async {
    // The test ticks itself, so no tick can come between the end of the hang and the count.
    const Duration interval = Duration(milliseconds: 20);
    late void Function() tick;
    await runZoned(
      () => started(tick: interval),
      zoneSpecification: ZoneSpecification(
        createPeriodicTimer: (Zone self, ZoneDelegate parent, Zone zone, Duration period, void Function(Timer) onTick) {
          if (period != interval) return parent.createPeriodicTimer(zone, period, onTick);
          final Timer idle = parent.createPeriodicTimer(zone, never, (Timer _) {});
          tick = () => onTick(idle);
          return idle;
        },
      ),
    );
    final Completer<void> all = Completer<void>();
    handedOver = (Envelope _) {
      if (received.length == 11) all.complete();
    };
    final Completer<void> hang = store.holdNextClaim = Completer<void>();
    transport.emit(event('e1'));
    await store.claimHeld.future;
    for (int i = 2; i < 12; i++) {
      transport.emit(event('e$i', at: 1000 + i));
      await wait(40);
      tick();
    }
    final int before = store.passes;
    hang.complete();
    await all.future;
    await pumpEventQueue();
    expect(store.passes - before, 1, reason: 'one pass for all that came, none for the ticks of the meantime');
    expect(received, <String>[for (int i = 1; i < 12; i++) 'e$i']);
  });

  testOnOwnTime('one whose receipt is never confirmed to the transport does not slow down the others', () async {
    await started();
    transport.holdConfirmation = 'e1';
    transport.emit(event('e1'));
    await wait(40);
    transport.emit(event('e2', at: 1001));
    await wait(60);
    expect(received, <String>['e1', 'e2']);
  });

  group('starts nothing', () {
    testOnOwnTime('before the start has stored what the server kept', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport()
        ..delay = const Duration(milliseconds: 250)
        ..enqueueBatch(<RawInboundEvent>[event('old', at: 1)]);
      addTearDown(fetch.dispose);
      final InboundPipe pipe = build(fetch: fetch);
      unawaited(pipe.start(processInterval: never));
      await wait(20);
      transport.emit(event('new', at: 2000));
      await wait(100);
      expect(received, isEmpty);
      await wait(400);
      expect(received, <String>['old', 'new']);
    });

    testOnOwnTime('while a later fetch is under way, and then hands over in order', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      addTearDown(fetch.dispose);
      final InboundPipe pipe = await started(pipe: build(fetch: fetch));
      fetch
        ..delay = const Duration(milliseconds: 200)
        ..enqueueBatch(<RawInboundEvent>[event('old', at: 1)]);
      final Future<int> draining = pipe.drainPending();
      transport.emit(event('new', at: 2000));
      await wait(100);
      expect(received, isEmpty);
      await draining;
      await wait(200);
      expect(received, <String>['old', 'new']);
    });

    testOnOwnTime('from a lost connection until the fetch after it is done', () async {
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      addTearDown(fetch.dispose);
      await started(pipe: build(fetch: fetch));
      fetch
        ..delay = const Duration(milliseconds: 200)
        ..enqueueBatch(<RawInboundEvent>[event('missed', at: 1)]);
      transport.emitConnectionEvent(InboundTransportConnectionState.disconnected);
      await wait(20);
      transport.emitConnectionEvent(InboundTransportConnectionState.connected);
      await wait(20);
      transport.emit(event('new', at: 2000)); // the first frame, which also starts the fetch
      await wait(100);
      expect(received, isEmpty);
      await wait(400);
      expect(received, <String>['missed', 'new']);
    });

    testOnOwnTime('after a pass that used up its time, or that the store failed: the tick goes on', () async {
      await started(
        pipe: build(drainBudget: Duration.zero, gap: Duration.zero, perEvent: const Duration(milliseconds: 1)),
      );
      for (int i = 0; i < 100; i++) {
        store.inbound.add(InboundEntry(eventId: 'b$i', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: i));
      }
      transport.emit(event('e1')); // a full batch, and with it the time is over
      await wait(200);
      expect(received, hasLength(100));
      transport.emit(event('e2', at: 1001));
      await wait(100);
      expect(received, hasLength(100));

      store.failNextRead = true;
      received.clear();
      await started(
        tick: const Duration(milliseconds: 300),
        pipe: build(gap: Duration.zero),
      );
      store.failNextRead = true;
      transport.emit(event('e3', at: 1002));
      await wait(40);
      final int passes = store.passes;
      transport.emit(event('e4', at: 1003));
      await wait(40);
      expect(store.passes - passes, lessThanOrEqualTo(1));
      await wait(500);
      expect(received, containsAll(<String>['e3', 'e4']));
    });

    testOnOwnTime('after rows of an earlier session could not be taken back: the tick tries again', () async {
      store.failRecovery = true;
      await started(tick: const Duration(milliseconds: 200));
      final int before = store.recoveries;
      for (int i = 0; i < 20; i++) {
        transport.emit(event('e$i', at: 1000 + i));
        await wait(20);
      }
      expect(store.recoveries - before, lessThanOrEqualTo(4));
      store.failRecovery = false;
      await wait(500);
      expect(received, hasLength(20));
    });

    testOnOwnTime('while the other process has the lease: it asks once and leaves the rest to the tick', () async {
      int asked = 0;
      bool isFree = false;
      await started(
        tick: const Duration(milliseconds: 500),
        pipe: build(
          gap: Duration.zero,
          lease: () async {
            asked++;
            return isFree ? () {} : null;
          },
        ),
      );
      for (int i = 0; i < 10; i++) {
        transport.emit(event('e$i', at: 1000 + i));
        await wait(10);
      }
      expect(asked, lessThanOrEqualTo(2), reason: 'one arrival, and a tick if it fell in here');
      expect(received, isEmpty);
      isFree = true;
      await wait(600);
      expect(received, hasLength(10));
      transport.emit(event('later', at: 3000));
      await wait(60);
      expect(received.last, 'later', reason: 'with the lease back, arrivals start passes again');
    });

    testOnOwnTime('while halted for a suspend, nor after a stop or a shutdown', () async {
      final InboundPipe pipe = await started();
      pipe.haltForSuspend();
      transport.emit(event('e1'));
      await wait(200);
      expect(received, isEmpty);
      expect(store.inbound.single.status, InboundEntryStatus.pending);

      pipe.stop();
      final int passes = store.passes;
      await wait(200);
      expect(store.passes, passes);

      await pipe.start(processInterval: never);
      await wait(200);
      expect(received, <String>['e1']);
      transport.emit(event('e2', at: 1001));
      await pipe.shutdown();
      final int afterShutdown = store.passes;
      await wait(200);
      expect(store.passes, afterShutdown);
    });
  });

  testOnOwnTime('one that failed waits its time, however many arrive', () async {
    await started();
    store.inbound.add(
      InboundEntry(
        eventId: 'later',
        eventName: 'direct_message',
        rawData: '{"text":"later"}',
        senderAddr: 's1',
        timestamp: 1,
        attempts: 1,
        nextAttemptAt: (await clock.now()).millisecondsSinceEpoch + 60000,
      ),
    );
    transport.emit(event('e1'));
    await wait(60);
    expect(received, <String>['e1']);
  });
}

class _CountingStore extends InMemoryEventStore {
  int passes = 0;
  bool failNextRead = false;
  Completer<void>? holdNextClaim;

  /// Completes once a claim waits for [holdNextClaim].
  final Completer<void> claimHeld = Completer<void>();
  final Map<String, Completer<void>> holdStoring = <String, Completer<void>>{};
  bool failRecovery = false;
  int recoveries = 0;

  @override
  Future<void> storeInboundRecordingProcessed(InboundEntry entry) async {
    await holdStoring[entry.eventId]?.future;
    await super.storeInboundRecordingProcessed(entry);
  }

  @override
  Future<int> requeueInFlight() async {
    recoveries++;
    if (failRecovery) throw StateError('the store cannot be written');
    return super.requeueInFlight();
  }

  @override
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs}) async {
    passes++;
    if (failNextRead) {
      failNextRead = false;
      throw StateError('the store cannot be read');
    }
    // In the order the SQLite store gives them.
    final List<InboundEntry> all = await super.getPendingInbound(limit: 1 << 30, nowMs: nowMs);
    all.sort((InboundEntry a, InboundEntry b) => a.timestamp.compareTo(b.timestamp));
    return all.take(limit).toList();
  }

  @override
  Future<bool> markProcessing(String eventId) async {
    final Completer<void>? hold = holdNextClaim;
    holdNextClaim = null;
    if (hold != null && !claimHeld.isCompleted) claimHeld.complete();
    await hold?.future;
    return super.markProcessing(eventId);
  }
}

class _Transport extends MockInboundTransport {
  String? holdConfirmation;

  @override
  Future<void> confirmAccepted(RawInboundEvent event) =>
      event.id == holdConfirmation ? Completer<void>().future : super.confirmAccepted(event);
}

class _JumpingClock extends OwnClock {
  Duration jumped = Duration.zero;

  @override
  Future<DateTime> now() async => (await super.now()).add(jumped);
}
