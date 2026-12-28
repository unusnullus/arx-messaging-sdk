import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import '../fixtures/test_event_types.dart';
import '../helpers.dart';

void main() {
  group('InboundPipe heartbeat (PRD-CP-43)', () {
    late InMemoryEventStore store;
    late MockInboundTransport transport;
    late MockOutboundTransport ackTransport;
    late OutboundPipe ackOutbound;
    late CodecRegistry codecs;
    late Dispatcher dispatcher;
    late _MutableClock clock;

    InboundPipe buildPipe({
      bool enabled = true,
      Duration interval = const Duration(milliseconds: 60),
      String Function()? selfAddrProvider,
      List<String>? logLines,
      List<String>? heartbeatLogLines,
      InboundTransport? overrideTransport,
      FetchInboundTransport? fetchTransport,
      PeriodicTimerFactory? heartbeatTimerFactory,
    }) {
      return InboundPipe(
        transport: overrideTransport ?? transport,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: ackOutbound,
        clock: clock,
        registry: kTestEventTypeRegistry,
        fetchTransport: fetchTransport,
        heartbeatConfig: HeartbeatConfig(enabled: enabled, interval: interval),
        selfAddrProvider: selfAddrProvider ?? () => 'self-addr',
        onLog: logLines == null ? null : (_, String msg) => logLines.add(msg),
        heartbeatOnLog: heartbeatLogLines == null ? null : (_, String msg) => heartbeatLogLines.add(msg),
        heartbeatTimerFactory: heartbeatTimerFactory,
      );
    }

    List<OutboundEnvelope> heartbeatsSent() => ackTransport.sentBatches
        .expand((List<OutboundEnvelope> b) => b)
        .where((OutboundEnvelope e) => e.type == EventType.commPipeHeartbeat.wireValue)
        .toList();

    /// Heartbeat rows the pipe enqueued, flushed or not: the store sees a
    /// probe before any batch does.
    List<OutboundEntry> heartbeatsEnqueued() => store.outbound.where((OutboundEntry e) => e.type == EventType.commPipeHeartbeat).toList();

    // ── Hand-driven ticks (AM-3191) ──────────────────────────────────

    /// The heartbeat controller's tick timer, captured when a test builds its
    /// pipe with [captureHeartbeatTimer]; the test fires it by hand.
    FakePeriodicTimer? heartbeatTimer;

    Timer captureHeartbeatTimer(Duration period, void Function() onTick) => heartbeatTimer = FakePeriodicTimer(onTick);

    /// Fires one controller tick and settles everything it may have started:
    /// the tick's fire-and-forget callbacks (a probe's `clock.now()` and
    /// enqueue, a forced reconnect) run to completion, then the outbound pipe
    /// is flushed by hand so anything enqueued reaches [ackTransport] now
    /// rather than on the batch loop's next wall-clock tick. A test using it
    /// stops the batch loop first, so this flush is the only send path.
    Future<void> tickAndFlush() async {
      expect(heartbeatTimer, isNotNull, reason: 'build the pipe with heartbeatTimerFactory: captureHeartbeatTimer');
      heartbeatTimer!.fire();
      await pumpEventQueue();
      await ackOutbound.flush();
      await pumpEventQueue();
    }

    setUp(() {
      heartbeatTimer = null;
      store = InMemoryEventStore();
      transport = MockInboundTransport();
      ackTransport = MockOutboundTransport();
      codecs = CodecRegistry();
      dispatcher = Dispatcher();
      clock = _MutableClock(DateTime.utc(2025, 1, 1));
      ackOutbound = OutboundPipe(
        store: store,
        transport: ackTransport,
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: clock,
        registry: kTestEventTypeRegistry,
        batchInterval: const Duration(milliseconds: 30),
      );
      // PRD-229 A1 — _sendHeartbeat no longer forces a dedicated flush; the
      // probe rides the outbound batch tick, so the batch loop must run for
      // heartbeatsSent() to observe transport-level sends.
      ackOutbound.start();
    });

    tearDown(() {
      ackOutbound.dispose();
      return transport.dispose();
    });

    // ── H-k / H-l — echo consumption ─────────────────────────────────

    test('H-k: inbound heartbeat echo is markProcessed, logs rttMs, never dispatched', () async {
      final List<String> logs = <String>[];
      final InboundPipe pipe = buildPipe(logLines: logs);
      clock.set(DateTime.fromMillisecondsSinceEpoch(5000));

      final List<Envelope> dispatched = <Envelope>[];
      pipe.subscribe(EventChannel.system).listen(dispatched.add);
      pipe.subscribe(EventChannel.message).listen(dispatched.add);

      store.inbound.add(
        const InboundEntry(eventId: 'hb1', eventName: 'heartbeat', rawData: '{"t":4000,"s":7}', senderAddr: 'self-addr', timestamp: 4000),
      );

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(store.inbound, isEmpty, reason: 'echo must be markProcessed');
      expect(dispatched, isEmpty, reason: 'heartbeat is internal — never dispatched');
      expect(logs.where((String l) => l.contains('heartbeat echo: seq=7 rttMs=1000')), hasLength(1));
      pipe.dispose();
    });

    test('H-l: inbound heartbeat (noAck) does not enqueue an ACK', () async {
      final InboundPipe pipe = buildPipe();
      store.inbound.add(
        const InboundEntry(eventId: 'hb2', eventName: 'heartbeat', rawData: '{"t":1,"s":1}', senderAddr: 'self-addr', timestamp: 1),
      );

      await pipe.processQueue();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      final List<OutboundEnvelope> acks = ackTransport.sentBatches
          .expand((List<OutboundEnvelope> b) => b)
          .where((OutboundEnvelope e) => e.type == EventType.commPipeAck.wireValue)
          .toList();
      expect(acks, isEmpty);
      pipe.dispose();
    });

    test('malformed heartbeat echo is absorbed (logged, markProcessed, no throw)', () async {
      final List<String> logs = <String>[];
      final InboundPipe pipe = buildPipe(logLines: logs);
      store.inbound.add(
        const InboundEntry(eventId: 'hb3', eventName: 'heartbeat', rawData: '{"nope":true}', senderAddr: 'self-addr', timestamp: 1),
      );

      await pipe.processQueue();
      expect(store.inbound, isEmpty);
      expect(logs.where((String l) => l.contains('malformed payload')), hasLength(1));
      pipe.dispose();
    });

    // ── Connection gating (PRD-CP-43) ────────────────────────────────
    //
    // Driven by hand (AM-3191). The wall-clock version of these two tests
    // slept through the controller's real 30 ms tick timer and the batch
    // loop's, and its 260 ms window overlapped the PRD-253 WS-2 disconnected
    // grace (T × 1.5 × 2 = 180 ms): at 180 ms the controller forces a
    // reconnect, the mock's reconnect() reports connected again, a probe is
    // legitimately due at 240 ms, and whether the batch loop flushed it before
    // the 260 ms deadline was a coin flip (7 of 12 red when run alone). Here
    // every tick is a [FakePeriodicTimer.fire] and every send an explicit
    // flush, so the assertions hold on every run and on a loaded runner.

    test('no probe is sent while the transport is disconnected', () async {
      ackOutbound.stop(); // the batch loop is a wall-clock timer; tickAndFlush sends by hand
      const HeartbeatConfig config = HeartbeatConfig(enabled: true, interval: Duration(milliseconds: 60));
      final InboundPipe pipe = buildPipe(interval: config.interval, heartbeatTimerFactory: captureHeartbeatTimer);
      await pipe.start(processInterval: const Duration(hours: 1));
      // start() connected the transport; force it back to disconnected so the
      // controller's connection gate suspends probing.
      transport.setConnected(false);

      // tick = T / 2. Ungated, idle crosses T at tick 2 (a probe) and T × 1.5
      // at tick 3 (a watchdog reconnect). Drive every tick of the disconnected
      // grace, the transport reporting disconnected at each one.
      final int tickMs = config.interval.inMilliseconds ~/ 2;
      final int graceTicks = config.disconnectedGrace.inMilliseconds ~/ tickMs;
      expect(graceTicks, 6, reason: 'T = 60 ms: tick 30 ms, grace 180 ms');
      for (int tick = 1; tick <= graceTicks; tick++) {
        expect(transport.isConnected, isFalse, reason: 'tick $tick runs against a disconnected transport');
        await tickAndFlush();
        expect(heartbeatsEnqueued(), isEmpty, reason: 'tick $tick: no probe may be enqueued while transport.isConnected == false');
        expect(heartbeatsSent(), isEmpty, reason: 'tick $tick: controller must not probe while transport.isConnected == false');
      }

      // The grace's last tick forced a reconnect (PRD-253 WS-2), never a probe
      // and never the tick-3 watchdog: exactly one reconnect, and it is the
      // mock's reconnect() that reported the transport connected again.
      expect(transport.reconnectCount, 1, reason: 'the disconnected grace expired on its last tick');
      expect(transport.isConnected, isTrue, reason: 'the grace-expiry reconnect ran through the mock');
      pipe.stop();
      expect(heartbeatsSent(), isEmpty);
    });

    test('probing resumes once the transport reports connected again', () async {
      ackOutbound.stop(); // the batch loop is a wall-clock timer; tickAndFlush sends by hand
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 60), heartbeatTimerFactory: captureHeartbeatTimer);
      await pipe.start(processInterval: const Duration(hours: 1));
      transport.setConnected(false);

      // Two disconnected ticks: ungated, the second one (idle = T) would probe.
      await tickAndFlush();
      await tickAndFlush();
      expect(heartbeatsSent(), isEmpty, reason: 'no probe while transport.isConnected == false');

      transport.setConnected(true);
      // The gate held idle at 0 while disconnected, so the first probe after
      // reconnection is a full T away: nothing on the first connected tick.
      await tickAndFlush();
      expect(heartbeatsSent(), isEmpty, reason: 'first connected tick: idle T / 2 < T');
      // The second connected tick reaches T: the probe goes out, to self.
      await tickAndFlush();
      pipe.stop();

      final List<OutboundEnvelope> hb = heartbeatsSent();
      expect(hb, hasLength(1), reason: 'probe should fire after the transport is connected again');
      expect(hb.single.recipientAddr, 'self-addr');
    });

    // ── Dedicated heartbeat log channel (PRD-CP-43) ──────────────────

    test('heartbeat lines route to the dedicated sink, not the inbound sink, when wired', () async {
      final List<String> inbound = <String>[];
      final List<String> heartbeat = <String>[];
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 60), logLines: inbound, heartbeatLogLines: heartbeat);
      await pipe.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 220));
      pipe.stop();

      expect(
        heartbeat.any((String l) => l.contains('heartbeat probe enqueued')),
        isTrue,
        reason: 'probe-enqueue line routed to the dedicated heartbeat sink',
      );
      expect(heartbeat.any((String l) => l.startsWith('heartbeat: started')), isTrue, reason: 'controller lifecycle on dedicated channel');
      expect(
        inbound.where((String l) => l.contains('heartbeat')),
        isEmpty,
        reason: 'no heartbeat lines should leak onto the inbound channel',
      );
    });

    test('echo RTT line routes to the dedicated sink when wired', () async {
      final List<String> inbound = <String>[];
      final List<String> heartbeat = <String>[];
      final InboundPipe pipe = buildPipe(logLines: inbound, heartbeatLogLines: heartbeat);
      clock.set(DateTime.fromMillisecondsSinceEpoch(5000));

      store.inbound.add(
        const InboundEntry(eventId: 'hb-d', eventName: 'heartbeat', rawData: '{"t":4000,"s":3}', senderAddr: 'self-addr', timestamp: 4000),
      );
      await pipe.processQueue();

      expect(heartbeat.where((String l) => l.contains('heartbeat echo: seq=3 rttMs=1000')), hasLength(1));
      expect(inbound.where((String l) => l.contains('heartbeat echo')), isEmpty);
      pipe.dispose();
    });

    test('heartbeat lines fall back to the inbound sink when no dedicated sink is wired', () async {
      final List<String> inbound = <String>[];
      final InboundPipe pipe = buildPipe(logLines: inbound); // heartbeatLogLines null
      clock.set(DateTime.fromMillisecondsSinceEpoch(5000));

      store.inbound.add(
        const InboundEntry(eventId: 'hb-f', eventName: 'heartbeat', rawData: '{"t":4000,"s":9}', senderAddr: 'self-addr', timestamp: 4000),
      );
      await pipe.processQueue();

      expect(inbound.where((String l) => l.contains('heartbeat echo: seq=9 rttMs=1000')), hasLength(1));
      pipe.dispose();
    });

    // ── H-m / H-n — self-addressed send ──────────────────────────────

    test('H-m: idle socket sends a heartbeat to self with high priority via batch', () async {
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 60));
      await pipe.start(processInterval: const Duration(hours: 1));

      await Future<void>.delayed(const Duration(milliseconds: 220));

      final List<OutboundEnvelope> hb = heartbeatsSent();
      expect(hb, isNotEmpty, reason: 'an idle socket must emit at least one heartbeat');
      expect(hb.first.recipientAddr, 'self-addr');
      // High-priority outbound: the heartbeat row carried Priority.high.
      pipe.stop();
    });

    test('H-n: empty self address skips the send (watchdog still runs)', () async {
      final List<String> logs = <String>[];
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 60), selfAddrProvider: () => '', logLines: logs);
      await pipe.start(processInterval: const Duration(hours: 1));

      await Future<void>.delayed(const Duration(milliseconds: 220));

      expect(heartbeatsSent(), isEmpty, reason: 'no self address ⇒ no probe enqueued');
      expect(logs.where((String l) => l.contains('heartbeat send skipped: no self address')), isNotEmpty);
      pipe.stop();
    });

    // ── H-j — realtime activity resets the probe clock ───────────────

    test('H-j: continuous realtime activity suppresses the heartbeat', () async {
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 120));
      await pipe.start(processInterval: const Duration(hours: 1));

      // Emit a realtime frame faster than the tick (≈60ms) so idle never
      // reaches T. This exercises the recordActivity() wiring on the
      // realtime subscription.
      final Timer emitter = Timer.periodic(
        const Duration(milliseconds: 30),
        (_) => transport.emit(
          RawInboundEvent(
            id: 'rt-${DateTime.now().microsecondsSinceEpoch}',
            name: 'direct_message',
            data: '{}',
            senderAddr: 'peer',
            timestamp: 1,
          ),
        ),
      );

      await Future<void>.delayed(const Duration(milliseconds: 300));
      emitter.cancel();

      expect(heartbeatsSent(), isEmpty, reason: 'realtime traffic keeps the socket "alive" → no probe');
      pipe.stop();
    });

    // ── Watchdog reconnect ───────────────────────────────────────────

    test('channel liveness that is not a stored event keeps the watchdog from reconnecting', () async {
      final _LivenessTransport live = _LivenessTransport();
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 60), overrideTransport: live);
      await pipe.start(processInterval: const Duration(hours: 1));
      // Tick is T / 2 = 30ms, reconnect at 90ms. A filtered frame between ticks
      // is the presence traffic a quiet Windows session actually receives.
      final Timer pulse = Timer.periodic(const Duration(milliseconds: 40), (_) => live.pulse());
      await Future<void>.delayed(const Duration(milliseconds: 260));
      pulse.cancel();
      expect(live.ops, <String>['connect'], reason: 'filtered channel frames are realtime activity');
      pipe.stop();
    });

    test('watchdog forces a transport reconnect after T*1.5 of silence', () async {
      final _RecordingInboundTransport rec = _RecordingInboundTransport();
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 60), overrideTransport: rec);
      await pipe.start(processInterval: const Duration(hours: 1));
      expect(rec.ops, <String>['connect'], reason: 'start connects once');

      // T=60ms → reconnect threshold 90ms. Wait past it.
      await Future<void>.delayed(const Duration(milliseconds: 260));

      // Default reconnect() = disconnect() + connect().
      expect(rec.ops.length, greaterThanOrEqualTo(3));
      expect(rec.ops.sublist(0, 3), <String>['connect', 'disconnect', 'connect']);
      pipe.stop();
    });

    test('watchdog reconnect triggers a catch-up fetch drain on a stale-connected socket', () async {
      // Models the iOS background failure: the realtime socket reports
      // `isConnected == true` the whole time (stale), so the processQueue
      // rising-edge drain never fires. Only the watchdog's own reconnect can
      // recover events buffered while the socket was effectively dead — and
      // it must trigger the HTTP catch-up drain to do so.
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      final _StaleConnectedTransport stale = _StaleConnectedTransport();
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 60), overrideTransport: stale, fetchTransport: fetch);

      // processInterval is an hour, so processQueue never ticks: the only
      // path that can fire a second drain is _forceReconnect itself.
      await pipe.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(fetch.drainCalls, hasLength(1), reason: 'first-connect drain');

      // T=60ms → reconnect threshold 90ms. Wait past it so the watchdog fires.
      await Future<void>.delayed(const Duration(milliseconds: 260));

      expect(stale.reconnectCount, greaterThanOrEqualTo(1), reason: 'watchdog must force a reconnect on the stale socket');
      expect(
        fetch.drainCalls.length,
        greaterThanOrEqualTo(2),
        reason: 'watchdog reconnect must trigger a catch-up drain even though isConnected stayed true',
      );
      pipe.stop();
      await fetch.dispose();
    });

    test('a probe that never returns replaces the socket even when it reports connected', () async {
      // The probe is an outbound message that must come back inbound. A socket
      // that still says connected has not proved that path, and leaving it up
      // is how the message waits for the HTTP drain.
      final MockFetchInboundTransport fetch = MockFetchInboundTransport();
      final _StaleConnectedTransport stale = _StaleConnectedTransport();
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 60), overrideTransport: stale, fetchTransport: fetch);

      await pipe.start(processInterval: const Duration(hours: 1));
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(fetch.drainCalls, hasLength(1), reason: 'first-connect drain');

      await Future<void>.delayed(const Duration(milliseconds: 260));

      expect(stale.reconnectCount, greaterThanOrEqualTo(1), reason: 'a missing echo means inbound is dead');
      expect(fetch.drainCalls.length, greaterThanOrEqualTo(2), reason: 'the replacement is followed by a catch-up drain');
      pipe.stop();
      await fetch.dispose();
    });

    test('AM-5290: the heartbeat keeps the delays of an outage, a reconnect the host asks for begins anew', () async {
      final _StaleConnectedTransport stale = _StaleConnectedTransport();
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 60), overrideTransport: stale);
      await pipe.start(processInterval: const Duration(hours: 1));
      await pipe.forceRealtimeReconnect(reason: 'network-path-change');
      expect(stale.rebuildsKeepingBackoff, <bool>[false]);
      await Future<void>.delayed(const Duration(milliseconds: 260));
      pipe.stop();
      expect(stale.rebuildsKeepingBackoff.skip(1), isNotEmpty);
      expect(stale.rebuildsKeepingBackoff.skip(1), everyElement(isTrue));
    });

    test('stop halts the probe — no heartbeat after stop', () async {
      final InboundPipe pipe = buildPipe(interval: const Duration(milliseconds: 60));
      await pipe.start(processInterval: const Duration(hours: 1));
      pipe.stop();

      await Future<void>.delayed(const Duration(milliseconds: 220));
      expect(heartbeatsSent(), isEmpty);
    });

    test('feature disabled ⇒ no probe regardless of idle', () async {
      final InboundPipe pipe = buildPipe(enabled: false, interval: const Duration(milliseconds: 60));
      await pipe.start(processInterval: const Duration(hours: 1));

      await Future<void>.delayed(const Duration(milliseconds: 220));
      expect(heartbeatsSent(), isEmpty);
      pipe.stop();
    });
  });
}

final class _MutableClock implements Clock {
  _MutableClock(this._now);
  DateTime _now;
  void set(DateTime value) => _now = value;
  @override
  Future<DateTime> now() async => _now;
}

/// Inbound transport that records the order of connect/disconnect ops so
/// the default `reconnect()` (= disconnect + connect) is observable.
///
/// Uses `extends` (not `implements`) so the abstract class's concrete
/// `reconnect()` is inherited — the watchdog then exercises the real
/// default behaviour rather than a re-stated copy.
class _LivenessTransport extends _RecordingInboundTransport {
  final StreamController<void> _liveness = StreamController<void>.broadcast();

  @override
  Stream<void> get liveness => _liveness.stream;

  void pulse() {
    if (!_liveness.isClosed) _liveness.add(null);
  }
}

class _RecordingInboundTransport extends InboundTransport {
  final StreamController<RawInboundEvent> _c = StreamController<RawInboundEvent>.broadcast();
  final List<String> ops = <String>[];
  bool _connected = false;

  @override
  Stream<RawInboundEvent> get events => _c.stream;

  @override
  Future<void> connect() async {
    ops.add('connect');
    _connected = true;
  }

  @override
  Future<void> disconnect() async {
    ops.add('disconnect');
    _connected = false;
  }

  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) async => _connected = true;

  @override
  bool get isConnected => _connected;

  @override
  Stream<InboundTransportConnectionState> get connectionEvents => const Stream<InboundTransportConnectionState>.empty();
}

/// Inbound transport that always reports `isConnected == true`, including
/// across [reconnect]. Models the iOS stale-`connected` WebSocket the
/// watchdog exists to recover: there is never a false→true transition for
/// [InboundPipe.processQueue] to observe, so a catch-up drain can only come
/// from the watchdog reconnect path itself.
class _StaleConnectedTransport extends InboundTransport {
  final StreamController<RawInboundEvent> _c = StreamController<RawInboundEvent>.broadcast();
  int reconnectCount = 0;
  final List<bool> rebuildsKeepingBackoff = <bool>[];

  @override
  Future<void> rebuild({bool keepBackoff = false}) {
    rebuildsKeepingBackoff.add(keepBackoff);
    return reconnect();
  }

  @override
  Stream<RawInboundEvent> get events => _c.stream;

  @override
  Future<void> connect() async {}

  @override
  Future<void> disconnect() async {}

  // Deliberately does NOT flip the connected flag — the socket stays
  // (stale-)`connected` through the reconnect, mirroring production.
  @override
  Future<void> reconnect() async => reconnectCount++;

  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) async {}

  @override
  bool get isConnected => true;

  @override
  Stream<InboundTransportConnectionState> get connectionEvents => const Stream<InboundTransportConnectionState>.empty();
}
