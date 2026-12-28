import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import '../fixtures/test_event_types.dart';
import '../helpers.dart';

/// PRD-235 / 235B — Layer A load harness: deterministic, in-process, NO server.
///
/// Drives the real [InboundPipe] + [InMemoryEventStore] (whose semantics mirror
/// the sqlite store's ON CONFLICT / status-guard / dedup contract) with a
/// high-volume synthetic event stream under injected fault conditions, and
/// asserts the message-loss invariants the whole PRD-235 body exists to
/// guarantee:
///   * exactly-once delivery of everything decodable (no loss, no duplicate),
///   * an undecryptable ciphertext is KEPT (quarantined), never silently dropped,
///   * a duplicate redelivery is deduped,
///   * a crash mid-flight never loses an event (it is re-delivered on restart),
///   * the commit-ledger (PRD-235B Phase C) re-delivers a dispatched-but-
///     uncommitted event after a crash.
///
/// Volume is CI-bounded by default; raise it with COMM_PIPE_STRESS_EVENTS for a
/// heavier local soak (the reconciler + invariants are identical at any scale).
int get _eventCount => int.tryParse(Platform.environment['COMM_PIPE_STRESS_EVENTS'] ?? '') ?? 1500;

/// Fault instruction carried IN the (synthetic) payload — the codec has no
/// access to the event-id, so the stream generator encodes the fault it wants.
enum _Fault { none, quarantine, transient }

/// Codec that JSON-decodes `{"seq":N,...}` and injects the payload's fault:
///   * `quarantine` → always throws a quarantine [CodecDecryptFailure] (kept, never delivered);
///   * `transient`  → throws a retryable failure the first `transientFails` times
///                    it decodes a given seq, then succeeds (recovers via backoff).
class _FaultCodec implements EventCodec {
  final int transientFails = 2;
  final Map<int, int> _remaining = <int, int>{};

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async =>
      throw UnimplementedError();

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    final Map<String, dynamic> payload = jsonDecode(encodedPayload) as Map<String, dynamic>;
    final _Fault fault = _Fault.values[payload['fault'] as int];
    final int seq = payload['seq'] as int;
    switch (fault) {
      case _Fault.quarantine:
        throw const CodecDecryptFailure(retryClass: InboundRetryClass.quarantine, reason: 'stress-quarantine');
      case _Fault.transient:
        final int left = _remaining.putIfAbsent(seq, () => transientFails);
        if (left > 0) {
          _remaining[seq] = left - 1;
          throw const CodecDecryptFailure(retryClass: InboundRetryClass.retryable, reason: 'stress-transient');
        }
        return payload;
      case _Fault.none:
        return payload;
    }
  }
}

final class _MutableClock implements Clock {
  _MutableClock(this._now);
  DateTime _now;
  void advance(Duration d) => _now = _now.add(d);
  @override
  Future<DateTime> now() async => _now;
}

void main() {
  group('InboundPipe loss-invariant stress (PRD-235 Layer A)', () {
    late InMemoryEventStore store;
    late MockInboundTransport transport;
    late MockOutboundTransport ackTransport;
    late OutboundPipe ackOutbound;
    late CodecRegistry codecs;
    late Dispatcher dispatcher;
    late _MutableClock clock;
    late List<Envelope> received;
    late StreamSubscription<Envelope> receivedSub;

    setUp(() {
      store = InMemoryEventStore();
      transport = MockInboundTransport();
      ackTransport = MockOutboundTransport();
      codecs = CodecRegistry();
      // One stateful fault codec per test (transient-fail counters reset each run).
      codecs.register(TestEventTypes.directMessage, _FaultCodec());
      dispatcher = Dispatcher();
      clock = _MutableClock(DateTime.utc(2025, 1, 1));
      ackOutbound = OutboundPipe(
        store: store,
        transport: ackTransport,
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: clock,
        registry: kTestEventTypeRegistry,
      );
      received = <Envelope>[];
      receivedSub = dispatcher.subscribe(EventChannel.message).listen(received.add);
    });

    tearDown(() async {
      await receivedSub.cancel();
      transport.dispose();
    });

    InboundPipe buildPipe({bool Function(EventType)? awaitInboundCommit}) => InboundPipe(
      transport: transport,
      store: store,
      codecs: codecs,
      dispatcher: dispatcher,
      ackOutbound: ackOutbound,
      clock: clock,
      registry: kTestEventTypeRegistry,
      handOverGrace: Duration.zero,
      awaitInboundCommit: awaitInboundCommit,
    );

    // Timestamps anchored near the clock's epoch (2025), NOT ~0: the quarantine
    // TTL sweep drops `failed` rows older than now−7d, so ancient (1970) synthetic
    // timestamps would be swept the instant they quarantine. Real events are ~now.
    final int tsBase = DateTime.utc(2025, 1, 1).millisecondsSinceEpoch;
    RawInboundEvent event(int seq, {_Fault fault = _Fault.none}) => RawInboundEvent(
      id: 'evt-$seq',
      name: 'direct_message',
      data: jsonEncode(<String, dynamic>{'seq': seq, 'fault': fault.index}),
      senderAddr: 'sender',
      timestamp: tsBase + seq,
      seqno: seq,
    );

    /// Runs the pipe to quiescence: repeatedly advances the clock past any retry
    /// backoff and processes until only quarantined (terminal `failed`) rows
    /// remain — i.e. nothing is pending / processing / awaiting sweep.
    Future<void> drain(InboundPipe pipe) async {
      for (int round = 0; round < 200; round++) {
        clock.advance(const Duration(minutes: 10)); // exceed the max inbound backoff
        await pipe.processQueue();
        await Future<void>.delayed(Duration.zero);
        final bool settled = store.inbound.every((InboundEntry e) => e.status == InboundEntryStatus.failed);
        if (settled) return;
      }
      fail('pipe did not drain within the round budget — a row is stuck');
    }

    /// Waits until every emitted event has been stored (the realtime `_onRawEvent`
    /// path is async, so a tight emit-loop stores lazily). Prevents a `dispose()`
    /// or a count-assert from racing ahead of the ingest — a harness artifact,
    /// not a pipe behaviour (in the field events arrive spread over time).
    Future<void> awaitStored(int expected) async {
      for (int round = 0; round < 5000 && store.inbound.length < expected; round++) {
        await Future<void>.delayed(Duration.zero);
      }
      expect(store.inbound.length, greaterThanOrEqualTo(expected), reason: 'ingest did not store every emitted event');
    }

    /// Dispatches every currently-pending row (one `processQueue` handles at most
    /// one `_batchLimit` batch, so a large backlog needs several passes). For
    /// durable (commit-ledger) events the dispatched rows stay `processing`.
    Future<void> dispatchAllPending(InboundPipe pipe) async {
      for (int round = 0; round < 5000; round++) {
        if (!store.inbound.any((InboundEntry e) => e.status == InboundEntryStatus.pending)) return;
        await pipe.processQueue();
        await Future<void>.delayed(Duration.zero);
      }
      fail('pending rows never drained');
    }

    List<int> receivedSeqs() => received.map((Envelope e) => e.payload['seq'] as int).toList();
    int keptQuarantined() => store.inbound.where((InboundEntry e) => e.status == InboundEntryStatus.failed).length;

    test('exactly-once delivery of all decodable events; quarantined kept, never delivered, never lost', () async {
      final int total = _eventCount;
      final InboundPipe pipe = buildPipe();
      addTearDown(pipe.dispose);
      await pipe.start(processInterval: const Duration(hours: 1));

      // Mix: ~80% clean, ~10% transient-fail-then-recover, ~10% permanent quarantine.
      final Set<int> quarantined = <int>{};
      final Set<int> transientish = <int>{};
      for (int seq = 0; seq < total; seq++) {
        final _Fault fault = seq % 10 == 0 ? _Fault.quarantine : (seq % 10 == 5 ? _Fault.transient : _Fault.none);
        if (fault == _Fault.quarantine) quarantined.add(seq);
        if (fault == _Fault.transient) transientish.add(seq);
        transport.emit(event(seq, fault: fault));
      }
      await awaitStored(total);
      await drain(pipe);

      final List<int> seqs = receivedSeqs();
      final Set<int> expectedDelivered = <int>{
        for (int s = 0; s < total; s++)
          if (!quarantined.contains(s)) s,
      };

      // No loss + no duplicate: every non-quarantined event delivered exactly once.
      expect(seqs.toSet(), equals(expectedDelivered), reason: 'a non-quarantined event was lost');
      expect(seqs.length, equals(expectedDelivered.length), reason: 'an event was delivered more than once');
      // Transient failures recovered (delivered), not lost.
      expect(expectedDelivered.containsAll(transientish), isTrue);
      // Quarantined ciphertext is KEPT (terminal failed row), never dispatched.
      expect(keptQuarantined(), equals(quarantined.length), reason: 'a quarantined event was not kept');
      expect(seqs.toSet().intersection(quarantined), isEmpty, reason: 'a quarantined event was delivered');
      // Nothing stranded pending/processing.
      expect(store.inbound.every((InboundEntry e) => e.status == InboundEntryStatus.failed), isTrue);
    });

    test('duplicate redelivery of every event is deduped to a single delivery', () async {
      final int total = _eventCount ~/ 3; // duplicates double the work; keep it bounded
      final InboundPipe pipe = buildPipe();
      addTearDown(pipe.dispose);
      await pipe.start(processInterval: const Duration(hours: 1));

      for (int seq = 0; seq < total; seq++) {
        transport.emit(event(seq));
        transport.emit(event(seq)); // byte-identical redelivery
      }
      await awaitStored(total);
      await drain(pipe);

      final List<int> seqs = receivedSeqs();
      expect(seqs.length, equals(total), reason: 'a duplicate was delivered twice');
      expect(seqs.toSet().length, equals(total));
    });

    test('a crash mid-flight loses nothing — every event survives requeue on restart', () async {
      final int total = _eventCount ~/ 3;
      final InboundPipe pipe1 = buildPipe();
      await pipe1.start(processInterval: const Duration(hours: 1));
      for (int seq = 0; seq < total; seq++) {
        transport.emit(event(seq));
      }
      await awaitStored(total); // every event durably stored before we "crash"
      // One partial pass, then "crash": dispose without fully draining. Some rows
      // are mid-flight (processing / dispatched-not-swept); the rest still pending.
      await pipe1.processQueue();
      pipe1.stop(); // "crash": stop the pipe but keep the shared dispatcher/observer alive (dispose() would close it)

      // Relaunch over the SAME store — start() runs requeueInFlight.
      final InboundPipe pipe2 = buildPipe();
      addTearDown(pipe2.dispose);
      await pipe2.start(processInterval: const Duration(hours: 1));
      await drain(pipe2);

      // No loss: every event delivered at least once across the two lifetimes
      // (a crash may re-deliver — handlers are idempotent by id, out of scope here).
      expect(receivedSeqs().toSet(), equals(<int>{for (int s = 0; s < total; s++) s}), reason: 'a crash lost an event');
    });

    test('commit-ledger (Phase C): a dispatched-but-uncommitted event is re-delivered after a crash', () async {
      final int total = _eventCount ~/ 5;
      // Treat every direct_message as durable → rows stay `processing` until confirmed.
      final InboundPipe pipe1 = buildPipe(awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage);
      await pipe1.start(processInterval: const Duration(hours: 1));
      for (int seq = 0; seq < total; seq++) {
        transport.emit(event(seq));
      }
      await awaitStored(total);
      await dispatchAllPending(pipe1); // dispatch every durable event; rows kept `processing`
      final int deliveredBeforeCrash = received.length;
      expect(deliveredBeforeCrash, equals(total), reason: 'durable events should still dispatch');

      // App commits only the first half, then crashes.
      for (int seq = 0; seq < total ~/ 2; seq++) {
        await pipe1.confirmCommitted('evt-$seq');
      }
      pipe1.stop(); // "crash": stop the pipe but keep the shared dispatcher/observer alive (dispose() would close it)
      await Future<void>.delayed(Duration.zero); // flush any trailing pipe1 dispatch microtasks

      // Relaunch: requeueInFlight re-queues the un-confirmed (still `processing`)
      // rows → they are re-delivered. The committed half is gone from the store.
      final InboundPipe pipe2 = buildPipe(awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage);
      addTearDown(pipe2.dispose);
      received.clear();
      await pipe2.start(processInterval: const Duration(hours: 1));
      await dispatchAllPending(pipe2);

      // The uncommitted half is re-delivered (no loss); the committed half is not.
      final Set<int> redelivered = receivedSeqs().toSet();
      final Set<int> uncommitted = <int>{for (int s = total ~/ 2; s < total; s++) s};
      expect(redelivered, equals(uncommitted), reason: 'the commit-ledger lost or duplicated an uncommitted event');
    });
  });
}
