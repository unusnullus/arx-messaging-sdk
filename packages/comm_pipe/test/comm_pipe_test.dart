import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

import 'helpers.dart';

void main() {
  group('CommPipe end-to-end', () {
    late InMemoryEventStore store;
    late MockOutboundTransport outTransport;
    late MockInboundTransport inTransport;
    late CommPipe pipe;

    setUp(() async {
      store = InMemoryEventStore();
      outTransport = MockOutboundTransport();
      inTransport = MockInboundTransport();

      pipe = CommPipe(
        config: const CommPipeConfig(batchIntervalMs: 50, processInterval: Duration(milliseconds: 50)),
        store: store,
        transports: TransportBundle(inbound: inTransport, outbound: outTransport),
        registry: kTestEventTypeRegistry,
      );
      await pipe.start();
    });

    tearDown(() => pipe.dispose());

    test('send enqueues to store and flush sends via transport', () async {
      final tickets = await pipe.send(type: TestEventTypes.directMessage, payload: {'text': 'hello'}, recipients: ['r1']);
      final ticket = tickets['r1']!;

      expect(store.outbound.length, 1);
      expect(ticket.currentStatus, EventStatus.queued);

      await pipe.flush();

      expect(outTransport.sentBatches.length, 1);
      expect(outTransport.sentBatches.first.length, 1);
    });

    test('status advances through lifecycle on flush', () async {
      final statuses = <EventStatus>[];
      final tickets = await pipe.send(type: TestEventTypes.directMessage, payload: {'text': 'hi'}, recipients: ['r1']);
      final ticket = tickets['r1']!;
      ticket.status.listen(statuses.add);

      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(statuses, contains(EventStatus.sending));
      expect(statuses, contains(EventStatus.sent));
    });

    test('markDelivered advances ticket to delivered', () async {
      final tickets = await pipe.send(
        type: TestEventTypes.incomingCall,
        payload: {'sdp': '...'},
        recipients: ['r1'],
        options: const SendOptions(priority: Priority.high),
      );
      final ticket = tickets['r1']!;

      await pipe.flush();
      pipe.markDelivered(ticket.eventId);

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(ticket.currentStatus, EventStatus.delivered);
    });

    test('cancel removes queued event and prevents send', () async {
      final tickets = await pipe.send(type: TestEventTypes.directMessage, payload: {'text': 'cancel me'}, recipients: ['r1']);
      final ticket = tickets['r1']!;

      expect(pipe.cancel(ticket.eventId), isTrue);
      await Future<void>.delayed(const Duration(milliseconds: 10));
      await pipe.flush();

      expect(outTransport.sentBatches, isEmpty);
      expect(store.outbound.where((e) => e.eventId == ticket.eventId), isEmpty);
      expect(ticket.currentStatus, EventStatus.cancelled);
    });

    test('inbound events are dispatched to subscribers', () async {
      final received = <Envelope>[];
      pipe.on(EventChannel.message).listen(received.add);

      inTransport.emit(
        RawInboundEvent(id: 'ev1', name: 'direct_message', data: b64('{"text":"hi"}'), senderAddr: 'sender1', timestamp: 1000),
      );

      await Future<void>.delayed(const Duration(milliseconds: 150));

      expect(received.length, 1);
      expect(received.first.payload['text'], 'hi');
      expect(received.first.sender, 'sender1');
    });

    test('duplicate inbound events are ignored', () async {
      final received = <Envelope>[];
      pipe.on(EventChannel.message).listen(received.add);

      final event = RawInboundEvent(
        id: 'ev_dup',
        name: 'direct_message',
        data: b64('{"text":"dup"}'),
        senderAddr: 'sender1',
        timestamp: 1000,
      );

      inTransport.emit(event);
      await Future<void>.delayed(const Duration(milliseconds: 10));
      inTransport.emit(event);
      await Future<void>.delayed(const Duration(milliseconds: 150));

      expect(received.length, 1);
    });

    test('onStatusChange emits globally', () async {
      final changes = <StatusChangeEvent>[];
      pipe.onStatusChange().listen(changes.add);

      await pipe.send(type: TestEventTypes.directMessage, payload: {'text': 'hi'}, recipients: ['r1']);
      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(changes, isNotEmpty);
      final sent = changes.where((c) => c.status == EventStatus.sent).toList();
      expect(sent, isNotEmpty);
      expect(sent.first.recipientAddr, 'r1');
      expect(sent.first.groupId, isNotEmpty);
    });

    test('onStatusChange emits per-recipient metadata for fanout sends', () async {
      final changes = <StatusChangeEvent>[];
      pipe.onStatusChange().listen(changes.add);

      await pipe.send(type: TestEventTypes.directMessage, payload: {'text': 'hi-group'}, recipients: ['r1', 'r2']);
      await pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 30));

      final sentEvents = changes.where((c) => c.status == EventStatus.sent).toList();
      expect(sentEvents.length, 2);
      expect(sentEvents.map((e) => e.recipientAddr).toSet(), {'r1', 'r2'});
      expect(sentEvents.map((e) => e.groupId).toSet().length, 1);
    });

    test('inbound processing sends outbound message_ack', () async {
      final received = <Envelope>[];
      pipe.on(EventChannel.message).listen(received.add);

      inTransport.emit(
        RawInboundEvent(id: 'ev_ack', name: 'direct_message', data: b64('{"text":"ack me"}'), senderAddr: 'sender_ack', timestamp: 3000),
      );

      await Future<void>.delayed(const Duration(milliseconds: 150));
      expect(received.length, 1);
      final ackEvents = outTransport.sentBatches
          .expand((batch) => batch)
          .where((event) => event.type == EventType.commPipeAck.wireValue)
          .toList();
      expect(ackEvents, isNotEmpty);
      expect(ackEvents.first.recipientAddr, 'sender_ack');
    });

    test('inbound message_ack marks outbound event delivered without echo ack', () async {
      final Map<String, SendTicket> tickets = await pipe.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'delivered-me'},
        recipients: const <String>['r1'],
      );
      final SendTicket ticket = tickets['r1']!;
      await pipe.flush();

      inTransport.emit(
        RawInboundEvent(
          id: 'ack_event_1',
          name: 'message_ack',
          data: '{"acknowledgedEventUuids":["${ticket.eventId}"]}',
          senderAddr: 'sender_ack',
          timestamp: 3001,
        ),
      );

      await Future<void>.delayed(const Duration(milliseconds: 150));

      expect(store.outbound.where((e) => e.eventId == ticket.eventId), isEmpty);

      final echoedAckEvents = outTransport.sentBatches
          .expand((batch) => batch)
          .where((event) => event.type == EventType.commPipeAck.wireValue && event.eventId != ticket.eventId)
          .toList();
      expect(echoedAckEvents, isEmpty);
    });

    test('inbound message_ack delivered by eventId only updates matching recipient ticket', () async {
      final Map<String, SendTicket> tickets = await pipe.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'group-ack'},
        recipients: const <String>['r1', 'r2'],
      );
      final SendTicket r1Ticket = tickets['r1']!;
      final SendTicket r2Ticket = tickets['r2']!;
      await pipe.flush();

      inTransport.emit(
        RawInboundEvent(
          id: 'ack_event_multi',
          name: 'message_ack',
          data: '{"acknowledgedEventUuids":["${r1Ticket.eventId}"]}',
          senderAddr: 'r1',
          timestamp: 3002,
        ),
      );

      await Future<void>.delayed(const Duration(milliseconds: 150));

      expect(r1Ticket.currentStatus, EventStatus.delivered);
      expect(store.outbound.where((e) => e.eventId == r1Ticket.eventId), isEmpty);
      expect(r2Ticket.currentStatus, EventStatus.sent);
      expect(store.outbound.where((e) => e.eventId == r2Ticket.eventId), isNotEmpty);
    });

    test('shutdown disconnects inbound transport before disposal', () async {
      await inTransport.connect();
      expect(inTransport.isConnected, isTrue);
      await pipe.shutdown();
      expect(inTransport.isConnected, isFalse);
    });

    test('connection state transitions to connected after wait', () async {
      await inTransport.disconnect();

      final states = <CommPipeConnectionState>[];
      pipe.onConnectionState().listen(states.add);

      await pipe.waitForConnection(timeout: const Duration(seconds: 1));
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(pipe.connectionState, CommPipeConnectionState.connected);
      expect(states, containsAllInOrder(<CommPipeConnectionState>[CommPipeConnectionState.connecting, CommPipeConnectionState.connected]));
    });

    test('connection state transitions to failed on wait error', () async {
      await inTransport.disconnect();
      inTransport.waitForConnectionError = TimeoutException('timeout');

      await expectLater(pipe.waitForConnection(timeout: const Duration(milliseconds: 1)), throwsA(isA<TimeoutException>()));
      expect(pipe.connectionState, CommPipeConnectionState.failed);
    });

    test('onConnectionState stream closes on dispose', () async {
      final done = expectLater(pipe.onConnectionState(), emitsDone);

      pipe.dispose();
      await done;
    });

    // ── PRD-CP-41 §A2 — custom eventId on send() ───────────────────────

    test('PRD-CP-41 A2: custom eventId is used verbatim as the wire id (single recipient)', () async {
      final Map<String, SendTicket> tickets = await pipe.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'preset-id'},
        recipients: const <String>['r1'],
        eventId: 'caller-supplied-id',
      );

      expect(tickets['r1']!.eventId, 'caller-supplied-id');
      expect(store.outbound.single.eventId, 'caller-supplied-id');
    });

    test('AM-2559: a supplied eventId that is already stored is rejected before a ticket exists', () async {
      final Map<String, SendTicket> first = await pipe.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'one'},
        recipients: const <String>['r1'],
        eventId: 'dup',
      );
      await expectLater(
        pipe.send(
          type: TestEventTypes.directMessage,
          payload: const <String, dynamic>{'text': 'two'},
          recipients: const <String>['r1'],
          eventId: 'dup',
        ),
        throwsA(isA<StateError>()),
      );
      expect(store.outbound.single.eventId, 'dup');
      expect(first['r1']!.eventId, 'dup', reason: 'the first send keeps its ticket');
    });

    test('AM-2559: two concurrent sends with one supplied eventId: one is stored, the other is rejected', () async {
      // Dispatched in the same turn, so the second would otherwise pass the
      // store read before the first has written its row.
      final Future<Map<String, SendTicket>> a = pipe.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'a'},
        recipients: const <String>['r1'],
        eventId: 'race',
      );
      final Future<Map<String, SendTicket>> b = pipe.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'b'},
        recipients: const <String>['r1'],
        eventId: 'race',
      );
      final List<Object> outcomes = await Future.wait(<Future<Object>>[
        a.then<Object>((Map<String, SendTicket> t) => t, onError: (Object e) => e),
        b.then<Object>((Map<String, SendTicket> t) => t, onError: (Object e) => e),
      ]);
      expect(outcomes.whereType<StateError>(), hasLength(1), reason: 'exactly one caller is refused');
      expect(outcomes.whereType<Map<String, SendTicket>>(), hasLength(1));
      expect(store.outbound.single.eventId, 'race');
    });

    test('PRD-CP-41 A2: ArgumentError when eventId is supplied with multiple recipients', () async {
      await expectLater(
        pipe.send(
          type: TestEventTypes.directMessage,
          payload: const <String, dynamic>{'text': 'multi'},
          recipients: const <String>['r1', 'r2'],
          eventId: 'cannot-share',
        ),
        throwsA(isA<ArgumentError>()),
      );
      expect(store.outbound, isEmpty);
    });

    test('PRD-CP-41 A2: custom eventId round-trips through Envelope.id on inbound dispatch', () async {
      // The pre-allocated id must propagate end-to-end so the app layer
      // can correlate inbound dispatch with the send ticket it created.
      final List<Envelope> received = <Envelope>[];
      pipe.on(EventChannel.message).listen(received.add);

      const String preset = 'preset-roundtrip-id';
      await pipe.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'rt'},
        recipients: const <String>['r1'],
        eventId: preset,
      );

      // Echo the same id back as if the peer received and forwarded it.
      inTransport.emit(
        RawInboundEvent(id: preset, name: 'direct_message', data: b64('{"text":"rt"}'), senderAddr: 'peer', timestamp: 1234),
      );

      await Future<void>.delayed(const Duration(milliseconds: 150));
      expect(received.single.id, preset);
    });

    // ── PRD-CP-41 §A3 — generateEventId() ─────────────────────────────

    test('PRD-CP-41 A3: generateEventId returns distinct values across consecutive calls', () async {
      final String a = await pipe.generateEventId();
      final String b = await pipe.generateEventId();

      expect(a, isNot(b));
      expect(a, isNotEmpty);
      expect(b, isNotEmpty);
    });

    test('PRD-CP-41 A3: generated ids are wire-compatible UUIDv7 (parseable + sortable)', () async {
      // UUIDv7 carries millisecond timestamp prefix → lexicographic
      // ordering matches creation order. This is the property callers
      // rely on when pre-allocating ids before enqueue.
      final String first = await pipe.generateEventId();
      await Future<void>.delayed(const Duration(milliseconds: 5));
      final String second = await pipe.generateEventId();

      // Standard 36-char canonical UUID with hyphens.
      expect(first, matches(RegExp(r'^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}$')));
      expect(second, matches(RegExp(r'^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}$')));
      expect(first.compareTo(second) < 0, isTrue, reason: 'UUIDv7 must sort by creation time');
    });

    // ── PRD-CP-41 §A4 — clearStore() ──────────────────────────────────

    test('PRD-CP-41 A4: clearStore empties both queues after enqueue + flush', () async {
      await pipe.send(type: TestEventTypes.directMessage, payload: const <String, dynamic>{'text': 'before'}, recipients: <String>['r1']);
      await pipe.flush();
      // Inbound side gets populated by the ACK echo path.
      inTransport.emit(
        const RawInboundEvent(id: 'inbound-1', name: 'direct_message', data: '{"text":"hi"}', senderAddr: 's1', timestamp: 100),
      );
      await Future<void>.delayed(const Duration(milliseconds: 30));

      // Pre-condition: at least one of the two queues had something
      // before clear() (the inbound row may already be processed-and-
      // removed by the time we get here, which is fine).
      await pipe.clearStore();

      expect(store.outbound, isEmpty);
      expect(store.inbound, isEmpty);
    });

    test('PRD-CP-41 A4: pipe remains usable after clearStore', () async {
      await pipe.clearStore();

      final Map<String, SendTicket> tickets = await pipe.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'post-clear'},
        recipients: const <String>['r1'],
      );
      expect(tickets['r1']!.currentStatus, EventStatus.queued);
      expect(store.outbound, hasLength(1));
    });

    // ── PRD-CP-41 §A5 — connection state lifecycle ────────────────────

    test('quiesceForSuspend with stopTransports disconnects and reports checkpointed', () async {
      await pipe.waitForConnection(timeout: const Duration(seconds: 1));
      expect(pipe.connectionState, CommPipeConnectionState.connected);

      final CommPipeSuspendOutcome outcome = await pipe.quiesceForSuspend();
      expect(pipe.connectionState, CommPipeConnectionState.disconnected);
      expect(outcome.drained, isTrue);
      expect(outcome.checkpointed, isTrue);
    });

    test('quiesceForSuspend with stopTransports false keeps the connection', () async {
      await pipe.waitForConnection(timeout: const Duration(seconds: 1));
      expect(pipe.connectionState, CommPipeConnectionState.connected);

      final CommPipeSuspendOutcome outcome = await pipe.quiesceForSuspend(stopTransports: false);
      expect(pipe.connectionState, CommPipeConnectionState.connected);
      expect(outcome.drained, isTrue);
      expect(outcome.checkpointed, isTrue);
    });

    test('resumeFromSuspend is callable after quiesceForSuspend', () async {
      await pipe.quiesceForSuspend();
      await pipe.resumeFromSuspend();
    });

    test('PRD-CP-41 A5: stop() advances connection state to disconnected', () async {
      await pipe.waitForConnection(timeout: const Duration(seconds: 1));
      expect(pipe.connectionState, CommPipeConnectionState.connected);

      pipe.stop();
      expect(pipe.connectionState, CommPipeConnectionState.disconnected);
    });

    test('AM-3870: vacateRealtime completes only after the realtime socket closes', () async {
      await pipe.waitForConnection(timeout: const Duration(seconds: 1));
      expect(inTransport.isConnected, isTrue);
      final Completer<void> gate = Completer<void>();
      inTransport.disconnectGate = gate;

      final Future<void> vacated = pipe.vacateRealtime();
      bool done = false;
      unawaited(vacated.whenComplete(() => done = true));
      await Future<void>.delayed(const Duration(milliseconds: 30));

      expect(done, isFalse, reason: 'the close is still in flight');
      expect(inTransport.disconnects, 1);
      expect(inTransport.isConnected, isTrue);

      gate.complete();
      await vacated;
      expect(inTransport.isConnected, isFalse);
      expect(pipe.connectionState, CommPipeConnectionState.disconnected);

      await pipe.vacateRealtime();
      expect(inTransport.disconnects, 2);
    });

    test('PRD-CP-41 A5: shutdown emits shuttingDown then disconnected', () async {
      final List<CommPipeConnectionState> states = <CommPipeConnectionState>[];
      pipe.onConnectionState().listen(states.add);

      await pipe.shutdown();
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(
        states,
        containsAllInOrder(<CommPipeConnectionState>[CommPipeConnectionState.shuttingDown, CommPipeConnectionState.disconnected]),
      );
    });

    test('shutdown releases the transport lifecycle subscription', () async {
      expect(inTransport.hasConnectionEventListener, isTrue);

      await pipe.shutdown();

      expect(inTransport.hasConnectionEventListener, isFalse);
    });

    test('PRD-CP-41 A5: _setConnectionState is a no-op when state is unchanged', () async {
      final List<CommPipeConnectionState> states = <CommPipeConnectionState>[];
      pipe.onConnectionState().listen(states.add);

      // Two consecutive stops: only the first transition is observable
      // because _setConnectionState short-circuits on equality.
      pipe.stop();
      pipe.stop();
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(states.where((CommPipeConnectionState s) => s == CommPipeConnectionState.disconnected), hasLength(1));
    });

    test('PRD-CP-41 A5: dispose() is idempotent for the connection-state stream', () async {
      pipe.dispose();
      // Second dispose must not throw "Bad state: Cannot add to closed
      // controller". The internal _connectionStreamClosed flag guards this.
      expect(pipe.dispose, returnsNormally);
    });

    // ── PRD-125 §8.3 — connection-state truth from runtime lifecycle ──

    test('PRD-125 T3-a: connectionState reaches connected via lifecycle event without waitForConnection()', () async {
      // Out of setUp the pipe is `connected` because waitForConnection
      // is implicitly invoked by `await pipe.start()` for the
      // mock-driven test setup. Reset to `idle` first via shutdown,
      // then prove that pure lifecycle drives it back to `connected`.
      await pipe.shutdown();
      expect(pipe.connectionState, CommPipeConnectionState.disconnected);

      // A fresh pipe started without an explicit waitForConnection().
      final InMemoryEventStore freshStore = InMemoryEventStore();
      final MockInboundTransport freshIn = MockInboundTransport();
      final MockOutboundTransport freshOut = MockOutboundTransport();
      final CommPipe freshPipe = CommPipe(
        config: const CommPipeConfig(batchIntervalMs: 50, processInterval: Duration(milliseconds: 50)),
        store: freshStore,
        transports: TransportBundle(inbound: freshIn, outbound: freshOut),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(freshPipe.dispose);

      expect(freshPipe.connectionState, CommPipeConnectionState.idle);

      // Simulate the runtime lifecycle producing a connected event —
      // this is what `_PusherChannelsRuntimeRunner._handleLifecycle`
      // does in production when Pusher reaches `establishedConnection`.
      freshIn.emitConnectionEvent(InboundTransportConnectionState.connected);
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(freshPipe.connectionState, CommPipeConnectionState.connected);
    });

    test('PRD-125 T3-b: connectionState transitions connected → disconnected on lifecycle disconnect', () async {
      await pipe.waitForConnection(timeout: const Duration(seconds: 1));
      expect(pipe.connectionState, CommPipeConnectionState.connected);

      inTransport.emitConnectionEvent(InboundTransportConnectionState.disconnected);
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(pipe.connectionState, CommPipeConnectionState.disconnected);
    });

    test('PRD-125 T3-c: recovery cycle emits connecting → disconnected → connecting → connected on the public stream', () async {
      // Build a fresh pipe with a NON-pre-connected mock so the
      // `connecting` lifecycle event is observable end-to-end.
      await pipe.shutdown();
      final InMemoryEventStore store2 = InMemoryEventStore();
      final MockInboundTransport in2 = MockInboundTransport();
      final MockOutboundTransport out2 = MockOutboundTransport();
      final CommPipe pipe2 = CommPipe(
        config: const CommPipeConfig(batchIntervalMs: 50, processInterval: Duration(milliseconds: 50)),
        store: store2,
        transports: TransportBundle(inbound: in2, outbound: out2),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(pipe2.dispose);

      final List<CommPipeConnectionState> states = <CommPipeConnectionState>[];
      pipe2.onConnectionState().listen(states.add);

      // Initial connect cycle, fully driven by lifecycle events (no
      // explicit waitForConnection so the runtime is the only signal
      // source — exactly mirrors production where the websocket
      // auto-establishes after start()).
      in2.emitConnectionEvent(InboundTransportConnectionState.connecting);
      await Future<void>.delayed(const Duration(milliseconds: 5));
      in2.emitConnectionEvent(InboundTransportConnectionState.connected);
      await Future<void>.delayed(const Duration(milliseconds: 5));

      // Lose the connection.
      in2.emitConnectionEvent(InboundTransportConnectionState.disconnected);
      await Future<void>.delayed(const Duration(milliseconds: 5));
      // Reconnect controller schedules an attempt (production runner
      // emits this from `onAttemptScheduled`).
      in2.emitConnectionEvent(InboundTransportConnectionState.connecting);
      await Future<void>.delayed(const Duration(milliseconds: 5));
      // Reconnect succeeds.
      in2.emitConnectionEvent(InboundTransportConnectionState.connected);
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(
        states,
        containsAllInOrder(<CommPipeConnectionState>[
          CommPipeConnectionState.connecting,
          CommPipeConnectionState.connected,
          CommPipeConnectionState.disconnected,
          CommPipeConnectionState.connecting,
          CommPipeConnectionState.connected,
        ]),
      );
    });

    test('PRD-125 T3-d: waitForConnection returns immediately when state is already connected', () async {
      // Drive to connected via lifecycle (not waitForConnection).
      inTransport.emitConnectionEvent(InboundTransportConnectionState.connected);
      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(pipe.connectionState, CommPipeConnectionState.connected);

      final Stopwatch sw = Stopwatch()..start();
      // The mock's waitForConnection would await internal state, but
      // CommPipe should short-circuit and not even call it.
      await pipe.waitForConnection(timeout: const Duration(seconds: 5));
      sw.stop();

      // No real wait occurred — should resolve in well under the timeout
      // and well under the default 10ms test scheduling tick.
      expect(sw.elapsedMilliseconds, lessThan(50));
      expect(pipe.connectionState, CommPipeConnectionState.connected);
    });

    test('PRD-125 T3-e: waitForConnection still produces failed state on timeout when not pre-connected', () async {
      await pipe.shutdown();
      // Build a fresh pipe whose mock raises a timeout.
      final InMemoryEventStore s = InMemoryEventStore();
      final MockInboundTransport i = MockInboundTransport();
      final MockOutboundTransport o = MockOutboundTransport();
      i.waitForConnectionError = TimeoutException('boom');
      final CommPipe p = CommPipe(
        store: s,
        transports: TransportBundle(inbound: i, outbound: o),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(p.dispose);

      await expectLater(p.waitForConnection(timeout: const Duration(milliseconds: 5)), throwsA(isA<TimeoutException>()));
      expect(p.connectionState, CommPipeConnectionState.failed);
    });

    test('AM-2324: a lost waiter must NOT flip a transport that is actually connected to `failed`', () async {
      // The inbound transport went `connected` (and
      // subscribed) while an accept-path waiter was parked; the waiter still
      // timed out and CommPipe recorded `connected → failed` for a healthy
      // socket. The fast path already treats `_inbound.isConnected` as
      // connected, so the failure branch must honour the same evidence.
      await pipe.shutdown();
      final InMemoryEventStore s = InMemoryEventStore();
      final MockInboundTransport i = MockInboundTransport();
      final MockOutboundTransport o = MockOutboundTransport();
      i.waitForConnectionError = TimeoutException('waiter lost');
      i.connectBeforeWaitError = true;
      final List<String> logs = <String>[];
      final CommPipe p = CommPipe(
        store: s,
        transports: TransportBundle(inbound: i, outbound: o),
        registry: kTestEventTypeRegistry,
        config: CommPipeConfig(inboundOnLog: (LogLevel level, String message) => logs.add(message)),
      );
      addTearDown(p.dispose);
      final List<CommPipeConnectionState> observed = <CommPipeConnectionState>[];
      p.onConnectionState().listen(observed.add);

      await expectLater(p.waitForConnection(timeout: const Duration(milliseconds: 5)), completes);

      expect(p.connectionState, CommPipeConnectionState.connected);
      await Future<void>.delayed(Duration.zero);
      expect(observed, isNot(contains(CommPipeConnectionState.failed)), reason: 'observers must not see a fake outage');
      expect(logs.any((String l) => l.contains('treating as connected, not failed (AM-2324)')), isTrue);
    });

    test('PRD-125 T3-f: dispose unsubscribes the connection-events listener', () async {
      pipe.dispose();
      // Emitting after dispose must not throw on the closed pipe stream.
      expect(() => inTransport.emitConnectionEvent(InboundTransportConnectionState.disconnected), returnsNormally);
    });

    test('PRD-125 T3-g: stream emits a stale disconnected before connecting does NOT flip idle pipe', () async {
      await pipe.shutdown();
      final InMemoryEventStore s = InMemoryEventStore();
      final MockInboundTransport i = MockInboundTransport();
      final MockOutboundTransport o = MockOutboundTransport();
      final CommPipe p = CommPipe(
        store: s,
        transports: TransportBundle(inbound: i, outbound: o),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(p.dispose);
      expect(p.connectionState, CommPipeConnectionState.idle);

      // Stale disconnected before any connect — must NOT flip idle pipe.
      i.emitConnectionEvent(InboundTransportConnectionState.disconnected);
      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(p.connectionState, CommPipeConnectionState.idle);
    });

    // ── PRD-125 §8.6 — forced drainPending (Phase 5) ──────────────────

    test('PRD-125 T5-g: drainPending() delegates to InboundPipe and returns the emit count', () async {
      // Tear down the default group pipe so we can wire a fetch transport.
      await pipe.shutdown();
      final InMemoryEventStore s = InMemoryEventStore();
      final MockInboundTransport i = MockInboundTransport();
      final MockOutboundTransport o = MockOutboundTransport();
      final MockFetchInboundTransport f = MockFetchInboundTransport()
        ..enqueueBatch(<RawInboundEvent>[]) // beside the connection
        ..enqueueBatch(<RawInboundEvent>[]) // first-connect drain
        ..enqueueBatch(<RawInboundEvent>[
          const RawInboundEvent(id: 'pulled-1', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1000),
          const RawInboundEvent(id: 'pulled-2', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1001),
          const RawInboundEvent(id: 'pulled-3', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1002),
        ]);
      final CommPipe p = CommPipe(
        store: s,
        transports: TransportBundle(inbound: i, outbound: o, fetch: f),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(() async {
        p.dispose();
        await f.dispose();
      });

      await p.start();
      // Wait for first-connect drain to finish so the next call is
      // an isolated forced drain.
      await Future<void>.delayed(const Duration(milliseconds: 50));

      final int count = await p.drainPending(timeout: const Duration(seconds: 1));
      expect(count, 3);
      expect(f.drainCalls, hasLength(3), reason: 'the two of a start + forced');
    });

    test('PRD-125 T5-g: drainPending() returns 0 when no fetch transport is configured', () async {
      // Default `pipe` in this group has no fetch transport.
      final int count = await pipe.drainPending();
      expect(count, 0);
    });

    test('PRD-125 T5-g: drainPending() coalesces concurrent callers onto a single drain', () async {
      await pipe.shutdown();
      final InMemoryEventStore s = InMemoryEventStore();
      final MockInboundTransport i = MockInboundTransport();
      final MockOutboundTransport o = MockOutboundTransport();
      final MockFetchInboundTransport f = MockFetchInboundTransport()
        ..delay = const Duration(milliseconds: 50)
        ..enqueueBatch(<RawInboundEvent>[]) // beside the connection
        ..enqueueBatch(<RawInboundEvent>[]) // first-connect drain
        ..enqueueBatch(<RawInboundEvent>[
          const RawInboundEvent(id: 'co-1', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 1000),
        ]);
      final CommPipe p = CommPipe(
        store: s,
        transports: TransportBundle(inbound: i, outbound: o, fetch: f),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(() async {
        p.dispose();
        await f.dispose();
      });

      await p.start();
      await Future<void>.delayed(const Duration(milliseconds: 200));
      expect(f.drainCalls, hasLength(2));

      final Future<int> a = p.drainPending();
      final Future<int> b = p.drainPending();
      final List<int> results = await Future.wait(<Future<int>>[a, b]);
      expect(results, <int>[1, 1]);
      expect(f.drainCalls, hasLength(3), reason: 'second forced drain coalesces');
    });
  });

  test('initial connection state is idle', () {
    final store = InMemoryEventStore();
    final pipe = CommPipe(
      store: store,
      transports: TransportBundle(inbound: MockInboundTransport(), outbound: MockOutboundTransport()),
      registry: kTestEventTypeRegistry,
    );

    expect(pipe.connectionState, CommPipeConnectionState.idle);
    pipe.dispose();
  });

  // ── PRD-CP-41 §A4 — clearStore() with no store wired ────────────────

  test('PRD-CP-41 A4: clearStore is a no-op on CommPipe.fromComponents with store=null', () async {
    final CodecRegistry codecs = CodecRegistry();
    final StatusTracker tracker = StatusTracker();
    final Dispatcher dispatcher = Dispatcher();
    final InMemoryEventStore backingStore = InMemoryEventStore();
    final MockOutboundTransport outTransport = MockOutboundTransport();
    final MockInboundTransport inTransport = MockInboundTransport();

    final OutboundPipe outboundPipe = OutboundPipe(
      store: backingStore,
      transport: outTransport,
      codecs: codecs,
      statusTracker: tracker,
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
    );
    final InboundPipe inboundPipe = InboundPipe(
      transport: inTransport,
      store: backingStore,
      codecs: codecs,
      dispatcher: dispatcher,
      ackOutbound: outboundPipe,
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
    );

    final CommPipe pipe = CommPipe.fromComponents(
      codecs: codecs,
      statusTracker: tracker,
      outbound: outboundPipe,
      inbound: inboundPipe,
      dispatcher: dispatcher,
      // store: null intentionally — exercises the early-return branch.
    );

    await expectLater(pipe.clearStore(), completes);
    pipe.dispose();
    inTransport.dispose();
  });
}
