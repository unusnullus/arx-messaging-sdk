import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-5305 — the state an event was encoded with is on the storage device before the event leaves.
void main() {
  late _Store store;
  late MockOutboundTransport transport;
  late List<String> timeline;
  late Future<void> Function() settle;
  late OutboundPipe pipe;
  late _Codec codec;

  OutboundPipe build({bool canSettle = true, Clock? clock, Future<void Function()?> Function()? lease}) => OutboundPipe(
    store: store,
    transport: transport,
    codecs: CodecRegistry()..register(TestEventTypes.directMessage, codec),
    statusTracker: StatusTracker(),
    clock: clock ?? SystemClock(),
    registry: kTestEventTypeRegistry,
    batchInterval: const Duration(hours: 1),
    shutdownGrace: const Duration(milliseconds: 50),
    acquireEncodeLease: lease,
    settleEncoded: canSettle ? () => settle() : null,
  );

  setUp(() {
    timeline = <String>[];
    store = _Store(timeline);
    codec = _Codec(timeline);
    transport = MockOutboundTransport()
      ..resultBuilder = (List<OutboundEnvelope> batch) {
        timeline.add('send ${batch.map((OutboundEnvelope e) => e.recipientAddr).join(',')}');
        return const BatchResult(serverTimestamp: 1, recipientResults: <RecipientResult>[], success: true);
      };
    settle = () async => timeline.add('settle');
    pipe = build();
  });

  tearDown(() => pipe.dispose());

  Future<Map<String, SendTicket>> text(List<String> to) =>
      pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'hi'}, recipients: to);
  Future<void> ack(String to) => pipe.enqueue(
    type: EventType.commPipeAck,
    payload: <String, dynamic>{
      'acknowledgedEventUuids': <String>['x'],
    },
    recipients: <String>[to],
  );

  /// An encrypted row as another process leaves it in the queue: this pipe knows nothing about its state.
  Future<void> fromElsewhere(String to, {EventType type = TestEventTypes.directMessage, int? seqno}) => store.put(
    OutboundEntry(groupId: 'g', eventId: 'x-$to', type: type, recipientAddr: to, encodedPayload: 'sealed', createdAt: 1, seqno: seqno),
  );

  test('an event is stored at once, settled beside it, and once more for the batch it leaves with', () async {
    final List<String> many = <String>[for (int i = 0; i < 12; i++) '$i'];
    await text(<String>['a', 'b']);
    expect(timeline, <String>['encode a', 'store a', 'encode b', 'store b', 'settle']);
    await _turn();
    await text(many);
    await _turn();
    timeline.clear();
    await pipe.flush();
    expect(timeline, <String>['settle', 'send a,b,${many.join(',')}']);
  });

  test('two writes that hang both count until both are back', () {
    fakeAsync((FakeAsync clock) {
      final List<Completer<void>> writes = <Completer<void>>[];
      settle = () {
        writes.add(Completer<void>());
        return writes.last.future;
      };
      unawaited(text(<String>['a']).then((_) => fromElsewhere('b')).then((_) => pipe.flush()));
      clock.elapse(const Duration(seconds: 6));
      expect(writes, hasLength(2));
      writes.first.complete();
      clock.flushMicrotasks();
      unawaited(text(<String>['c']));
      clock.flushMicrotasks();
      expect(writes, hasLength(2), reason: 'the second one is still out');
      writes.last.complete();
      clock.flushMicrotasks();
      unawaited(text(<String>['d']));
      clock.flushMicrotasks();
      expect(writes, hasLength(3));
    });
  });

  test('texts in a row are stored and leave in their order while a write hangs, and share the next one', () {
    fakeAsync((FakeAsync clock) {
      final List<Completer<void>> writes = <Completer<void>>[];
      settle = () {
        writes.add(Completer<void>());
        return writes.last.future;
      };
      for (int i = 0; i < 5; i++) {
        unawaited(text(<String>['bob']));
        clock.flushMicrotasks();
      }
      expect(store.outbound, hasLength(5), reason: 'none of them is only in memory');
      expect(writes, hasLength(1));
      writes.single.complete();
      clock.flushMicrotasks();
      expect(writes, hasLength(2), reason: 'one for the four that came meanwhile');

      final List<String> stored = <String>[for (final OutboundEntry e in store.outbound) e.eventId];
      unawaited(pipe.flush());
      clock.flushMicrotasks();
      expect(transport.sentBatches, isEmpty);
      clock.elapse(const Duration(seconds: 6));
      expect(<String>[for (final OutboundEnvelope e in transport.sentBatches.single) e.eventId], stored);
    });
  });

  test('what is stored is settled also when the next recipient cannot be stored', () async {
    int asked = 0;
    store.onSeqno = () {
      if (++asked == 2) throw StateError('disk full');
    };
    await expectLater(text(<String>['a', 'b']), throwsStateError);
    expect(timeline, <String>['encode a', 'store a', 'encode b', 'settle']);
  });

  test('not for a batch with nothing encrypted in it, nor without a batch', () async {
    await pipe.flush();
    await ack('b');
    await pipe.flush();
    expect(timeline, <String>['store b', 'send b']);
  });

  test('also for rows another process has queued, and for a plain type that was encrypted all the same', () async {
    await fromElsewhere('a');
    await pipe.flush();
    await fromElsewhere('b', type: EventType.commPipeAck, seqno: 7);
    await pipe.flush();
    expect(timeline, <String>['settle', 'send a', 'settle', 'send b']);
  });

  test('a row queued while it settles leaves with the next batch, settled again', () async {
    await fromElsewhere('a');
    settle = () async {
      timeline.add('settle');
      if (timeline.length == 1) await fromElsewhere('b');
    };
    await pipe.flush();
    await pipe.flush();
    expect(timeline, <String>['settle', 'send a', 'settle', 'send b']);
  });

  test('when it fails, the text leaves as ever, after one more try', () async {
    settle = () async {
      timeline.add('fails');
      throw StateError('disk full');
    };
    await text(<String>['a']);
    await pipe.flush();
    expect(timeline, <String>['encode a', 'store a', 'fails', 'fails', 'send a']);
  });

  test('when it hangs, one batch waits five seconds, the next ones not at all, and later ones a second', () {
    fakeAsync((FakeAsync clock) {
      Completer<void> hanging = Completer<void>();
      int calls = 0;
      settle = () {
        calls++;
        return hanging.future;
      };

      /// How long a row took to leave, in steps of 100 ms.
      Duration leaves(String to) {
        unawaited(fromElsewhere(to).then((_) => pipe.flush()));
        final Duration from = clock.elapsed;
        clock.flushMicrotasks();
        while (!timeline.contains('send $to')) {
          clock.elapse(const Duration(milliseconds: 100));
        }
        return clock.elapsed - from;
      }

      expect(leaves('a'), const Duration(seconds: 5));
      expect(leaves('b'), Duration.zero);
      expect(leaves('c'), Duration.zero);
      expect(calls, 1, reason: 'no second write behind one that hangs');

      hanging.completeError(StateError('late'));
      clock.flushMicrotasks();
      hanging = Completer<void>();
      expect(leaves('d'), const Duration(seconds: 1), reason: 'the device was sick a moment ago');

      hanging.complete();
      clock.flushMicrotasks();
      expect(leaves('e'), Duration.zero);
      hanging = Completer<void>();
      expect(leaves('f'), const Duration(seconds: 5), reason: 'one was in time: all is as before');
      expect(calls, 4);
    });
  });

  test('a host without such a state sends as ever', () async {
    pipe.dispose();
    pipe = build(canSettle: false);
    await text(<String>['a']);
    await pipe.flush();
    expect(timeline, <String>['encode a', 'store a', 'send a']);
  });

  group('while it settles or reads,', () {
    late Completer<void> settling;

    setUp(() {
      settling = Completer<void>();
      settle = () {
        timeline.add('settle');
        return settling.future;
      };
    });

    test('a pipe shut down sends nothing any more, and the event is queued again, not sending', () async {
      final Map<String, SendTicket> tickets = await text(<String>['a']);
      final Future<void> flush = pipe.flush();
      await _turn();
      expect(tickets['a']!.currentStatus, EventStatus.sending);
      expect(await pipe.shutdown(), OutboundShutdownOutcome.timedOut);
      settling.complete();
      await flush;
      expect(timeline, isNot(contains('send a')));
      expect(store.outbound, hasLength(1));
      expect(tickets['a']!.currentStatus, EventStatus.queued);
    });

    test('a pipe shut down before the queue was read does not touch the key store any more', () async {
      settling.complete();
      final Map<String, SendTicket> tickets = await text(<String>['a']);
      await fromElsewhere('b');
      await _turn();
      timeline.clear();
      final List<EventStatus> seen = <EventStatus>[];
      tickets['a']!.status.listen(seen.add);
      final Completer<void> reading = store.readGate = Completer<void>();
      final Future<void> flush = pipe.flush();
      expect(await pipe.shutdown(), OutboundShutdownOutcome.timedOut);
      reading.complete();
      await flush;
      await _turn();
      expect(timeline, isEmpty);
      expect(seen, isNot(contains(EventStatus.sending)));
      expect(store.outbound, hasLength(2));
    });

    test('a shutdown waits within its grace for the write beside the storing', () async {
      await text(<String>['a']);
      bool isDown = false;
      final Future<OutboundShutdownOutcome> shutdown = pipe.shutdown(grace: const Duration(seconds: 5))
        ..then((_) => isDown = true).ignore();
      await _turn();
      expect(isDown, isFalse);
      settling.complete();
      expect(await shutdown, OutboundShutdownOutcome.drained);
    });

    test('and no longer', () async {
      await text(<String>['a']);
      expect(await pipe.shutdown(), OutboundShutdownOutcome.timedOut);
      expect(store.outbound, hasLength(1));
    });

    test('a wiped batch does not leave, and its tickets end', () async {
      final Map<String, SendTicket> tickets = await text(<String>['b']);
      timeline.clear();
      await fromElsewhere('a');
      final Future<void> flush = pipe.flush();
      await _turn();
      pipe
        ..stop()
        ..discardRunning();
      store.outbound.clear();
      settling.complete();
      await flush;
      expect(timeline, isNot(contains(startsWith('send'))));
      expect(tickets['b']!.currentStatus, EventStatus.failed);
    });

    test('a text that began before a wipe does not come back after it, however early it was', () async {
      final Completer<DateTime> hour = Completer<DateTime>();
      pipe.dispose();
      pipe = build(clock: _LateClock(hour.future));
      final Future<Map<String, SendTicket>> sending = text(<String>['a']);
      await _turn();
      pipe.discardRunning();
      hour.complete(DateTime.utc(2026));
      expect((await sending)['a']!.currentStatus, EventStatus.failed);
      expect(timeline, isEmpty);
      expect(store.outbound, isEmpty);
    });

    test('nor is it encrypted when the wipe comes while it waits for the lease', () async {
      final Completer<void Function()> lease = Completer<void Function()>();
      int released = 0;
      pipe.dispose();
      pipe = build(lease: () => lease.future);
      final Future<Map<String, SendTicket>> sending = text(<String>['a']);
      await _turn();
      pipe.discardRunning();
      lease.complete(() => released++);
      expect((await sending)['a']!.currentStatus, EventStatus.failed);
      expect(timeline, isEmpty);
      expect(released, 1);
    });

    test('nor one that was wiped in the last moment before it is stored', () async {
      store.onSeqno = pipe.discardRunning;
      expect((await text(<String>['a']))['a']!.currentStatus, EventStatus.failed);
      expect(timeline, <String>['encode a']);
    });

    test('nor does it take out what was sent after the wipe', () async {
      settling.complete();
      Future<Map<String, SendTicket>> replaceable() => pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'hi'},
        recipients: <String>['a'],
        options: const SendOptions(replaceKey: 'k'),
      );
      final Completer<void> encoding = codec.gate = Completer<void>();
      final Future<void> old = replaceable();
      await _turn();
      pipe.discardRunning();
      codec.gate = null;
      final SendTicket fresh = (await replaceable())['a']!;
      encoding.complete();
      await old;
      expect(fresh.currentStatus, EventStatus.queued);
      expect(store.outbound.single.eventId, fresh.eventId);
    });

    test('a cancelled event says nothing about the next one under its id', () async {
      final List<Completer<void>> writes = <Completer<void>>[];
      settle = () {
        writes.add(Completer<void>());
        return writes.last.future;
      };
      Future<Map<String, SendTicket>> same() => pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'hi'},
        recipients: <String>['a'],
        eventId: 'e',
      );
      final SendTicket first = (await same())['a']!;
      expect(first.cancel(), isTrue);
      await _turn();
      writes.single.complete();
      await _turn();
      await same();
      final Future<void> flush = pipe.flush();
      await _turn();
      expect(timeline, isNot(contains('send a')));
      for (final Completer<void> write in writes.skip(1)) {
        write.complete();
      }
      await flush;
      expect(timeline.last, 'send a');
    });

    test('nor does a wiped one about the next one under its id', () async {
      Future<SendTicket> same() async => (await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'hi'},
        recipients: <String>['a'],
        eventId: 'e',
      ))['a']!;
      await same();
      final Future<void> flush = pipe.flush();
      await _turn();
      pipe.discardRunning();
      store.outbound.clear();
      final SendTicket second = await same();
      settling.complete();
      await flush;
      expect(second.currentStatus, EventStatus.queued);
      expect(store.outbound, hasLength(1));
    });

    test('a wipe ends a message to many where it is: neither encrypted nor stored for the rest', () async {
      codec.onEncode = (String recipient) {
        if (recipient == '3') pipe.discardRunning();
      };
      final Map<String, SendTicket> tickets = await text(<String>[for (int i = 0; i < 9; i++) '$i']);
      expect(timeline.where((String e) => e.startsWith('encode')), hasLength(4));
      expect(timeline.where((String e) => e.startsWith('store')), hasLength(3));
      expect(<EventStatus>{for (int i = 3; i < 9; i++) tickets['$i']!.currentStatus}, <EventStatus>{EventStatus.failed});
    });

    test('a wipe forgets what was settled', () async {
      await text(<String>['a']);
      pipe.discardRunning();
      store.outbound.clear();
      settling.complete();
      await _turn();
      settle = () async => timeline.add('settle again');
      await fromElsewhere('b');
      await pipe.flush();
      expect(timeline, <String>['encode a', 'store a', 'settle', 'settle again', 'send b']);
    });
  });

  group('a host about to be suspended', () {
    const Duration limit = Duration(milliseconds: 60);
    late Completer<void> settling;

    setUp(() {
      settling = Completer<void>();
      settle = () {
        timeline.add('settle');
        return settling.future;
      };
    });

    test('waits for a write that runs, not for the answer of the batch behind it', () async {
      transport.gate = Completer<void>();
      await fromElsewhere('a');
      final Future<void> flush = pipe.flush();
      await _turn();
      bool isReady = false;
      final Future<void> pause = pipe.quiesceForSuspend(timeout: const Duration(seconds: 5));
      pause.then((_) => isReady = true).ignore();
      await Future<void>.delayed(limit);
      expect(isReady, isFalse);
      settling.complete();
      await pause;
      await _turn();
      expect(transport.sentBatches, hasLength(1), reason: 'on its way, and unanswered');
      transport.gate!.complete();
      await flush;
    });

    test('waits for no longer than it has, and no other write begins', () async {
      await text(<String>['a']);
      await text(<String>['b']);
      await pipe.quiesceForSuspend(timeout: limit);
      settling.complete();
      await _turn();
      expect(timeline.where((String e) => e == 'settle'), hasLength(1));
    });

    test('waits for a write that takes too long just then, but not for one that is late already', () {
      fakeAsync((FakeAsync clock) {
        unawaited(fromElsewhere('a').then((_) => pipe.flush()));
        clock.elapse(const Duration(seconds: 4));
        bool isReady = false;
        unawaited(pipe.quiesceForSuspend(timeout: const Duration(seconds: 2)).then((_) => isReady = true));
        clock.elapse(const Duration(milliseconds: 1900));
        expect(timeline, <String>['settle', 'send a'], reason: 'the batch waited its five seconds');
        expect(isReady, isFalse, reason: 'the write itself is still in the store');
        clock.elapse(const Duration(milliseconds: 200));
        expect(isReady, isTrue);

        unawaited(pipe.quiesceForSuspend(timeout: const Duration(seconds: 2)).then((_) => isReady = true));
        isReady = false;
        clock.flushMicrotasks();
        expect(isReady, isTrue);
      });
    });

    test('from then on everything leaves without a write: a batch being read, an acknowledgement, a text being encrypted', () async {
      settling.complete();
      await fromElsewhere('a');
      final Completer<void> reading = store.readGate = Completer<void>();
      final Completer<void> encoding = codec.gate = Completer<void>();
      final Future<void> sending = text(<String>['c']);
      final Future<void> flush = pipe.flush();
      await _turn();
      await pipe.quiesceForSuspend(timeout: limit);
      reading.complete();
      await flush;
      await ack('b');
      await pipe.flush();
      encoding.complete();
      await sending;
      await pipe.flush();
      expect(timeline, <String>['encode c', 'send a', 'store b', 'send b', 'store c', 'send c']);
    });

    test('and with one again after the next start, or once somebody encrypts again', () async {
      settling.complete();
      await pipe.quiesceForSuspend(timeout: limit);
      pipe.start();
      await fromElsewhere('a');
      await pipe.flush();
      await pipe.quiesceForSuspend(timeout: limit);
      await text(<String>['b']);
      await _turn();
      await pipe.flush();
      expect(timeline, <String>['settle', 'send a', 'encode b', 'store b', 'settle', 'settle', 'send b']);
    });
  });

  group('CommPipe', () {
    late CommPipe commPipe;
    late Completer<void> settling;

    setUp(() async {
      settling = Completer<void>();
      settle = () {
        timeline.add('settle');
        return settling.future;
      };
      commPipe = CommPipe(
        registry: kTestEventTypeRegistry,
        config: CommPipeConfig(batchIntervalMs: 3600000, settleEncoded: () => settle()),
        store: store,
        transports: TransportBundle(inbound: MockInboundTransport(), outbound: transport),
      );
      addTearDown(commPipe.dispose);
      await fromElsewhere('a');
    });

    for (final bool isInCall in <bool>[false, true]) {
      test('waits at a pause for a write that runs${isInCall ? ', in a call too' : ''}', () async {
        final Future<void> flush = commPipe.flush();
        await _turn();
        bool isReady = false;
        final Future<void> pause = commPipe.quiesceForSuspend(stopTransports: !isInCall, drainTimeout: const Duration(seconds: 5));
        pause.then((_) => isReady = true).ignore();
        await Future<void>.delayed(const Duration(milliseconds: 60));
        expect(isReady, isFalse);
        settling.complete();
        await pause;
        await flush;
        expect(timeline, <String>['settle', 'send a']);
      });
    }

    test('ends a pause when the host is back, also without a start, as after one in a call', () async {
      settling.complete();
      await commPipe.quiesceForSuspend(stopTransports: false);
      await commPipe.flush();
      await fromElsewhere('b');
      await commPipe.resumeFromSuspend();
      await commPipe.flush();
      expect(timeline, <String>['send a', 'settle', 'send b']);
    });

    test('discards the batch in hand when the store is cleared', () async {
      final Future<void> flush = commPipe.flush();
      await _turn();
      commPipe.stop();
      await commPipe.clearStore();
      settling.complete();
      await flush;
      expect(timeline, <String>['settle']);
      expect(store.outbound, isEmpty);
    });

    for (final bool isClosed in <bool>[false, true]) {
      test('keeps it, unsent, when the store cannot be cleared${isClosed ? ', and lets it go with a store that is closed' : ''}', () async {
        store.clearError = StateError('disk full');
        final SendTicket ticket = (await commPipe.send(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'hi'},
          recipients: <String>['b'],
        ))['b']!;
        final Future<void> flush = commPipe.flush();
        await _turn();
        await expectLater(commPipe.clearStore(), throwsStateError);
        if (isClosed) store.lookupError = StateError('closed');
        settling.complete();
        await flush;
        expect(transport.sentBatches, isEmpty);
        expect(ticket.currentStatus, isClosed ? EventStatus.failed : EventStatus.queued);
        expect(store.outbound, hasLength(2));
      });
    }
  });
}

class _LateClock implements Clock {
  _LateClock(this._hour);
  final Future<DateTime> _hour;

  @override
  Future<DateTime> now() => _hour;
}

Future<void> _turn() => Future<void>.delayed(Duration.zero);

/// Notes what is stored through the pipe. Its next read of the queue can be held up.
class _Store extends InMemoryEventStore {
  _Store(this._timeline);
  final List<String> _timeline;
  Completer<void>? readGate;
  void Function()? onSeqno;
  Object? clearError;
  Object? lookupError;

  @override
  Future<int> allocateSeqno(String recipientAddr) {
    onSeqno?.call();
    return super.allocateSeqno(recipientAddr);
  }

  @override
  Future<void> enqueue(OutboundEntry entry) {
    _timeline.add('store ${entry.recipientAddr}');
    return put(entry);
  }

  Future<void> put(OutboundEntry entry) => super.enqueue(entry);

  @override
  Future<void> clear() async => clearError == null ? outbound.clear() : throw clearError!;

  @override
  Future<bool> hasOutboundEvent(String eventId) async => lookupError == null ? super.hasOutboundEvent(eventId) : throw lookupError!;

  @override
  Future<List<OutboundEntry>> dequeueReady({
    int limit = 100,
    Duration cooldown = const Duration(seconds: 60),
    int? maxAttempts,
    Set<String> excluding = const <String>{},
  }) async {
    await readGate?.future;
    return super.dequeueReady(limit: limit, cooldown: cooldown, maxAttempts: maxAttempts, excluding: excluding);
  }
}

class _Codec implements EventCodec {
  _Codec(this._timeline);
  final List<String> _timeline;
  Completer<void>? gate;
  void Function(String recipient)? onEncode;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async {
    _timeline.add('encode $recipientId');
    await gate?.future;
    onEncode?.call(recipientId);
    return 'sealed';
  }

  @override
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required EventType type, String? encryptionType}) =>
      throw UnimplementedError();
}
