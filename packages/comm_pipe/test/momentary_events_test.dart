import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:comm_pipe/src/store/impl/file_sync.dart' show syncFileForTest;
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// Events that are worth nothing a few seconds later stay in memory, on both sides. [_typing] is one; [_online] is of the same channel
/// and not marked, and [TestEventTypes.directMessage] stands for everything that must not get lost.
const EventType _typing = EventType('chat_typing', EventChannel.presence, batchNode: 'chats.typing', encrypt: false, momentary: true);
const EventType _online = TestEventTypes.userOnline;

final EventTypeRegistry _registry = EventTypeRegistry(<EventType>[
  for (final EventType type in TestEventTypes.values)
    if (type != _typing) type,
  _typing,
]);

void main() {
  // They end a store in the middle of things and delete its folder at once.
  setUpAll(() => syncFileForTest = (_) async {});
  tearDownAll(() => syncFileForTest = null);

  late _Store store;
  late MockOutboundTransport sent;
  late StatusTracker tracker;
  late OutboundPipe outbound;
  late _SlowCodec codec;

  setUp(() {
    store = _Store();
    sent = MockOutboundTransport();
    tracker = StatusTracker();
    codec = _SlowCodec();
    outbound = OutboundPipe(
      store: store,
      transport: sent,
      codecs: CodecRegistry()..register(_typing, codec),
      statusTracker: tracker,
      clock: SystemClock(),
      registry: _registry,
    );
  });

  tearDown(() => outbound.stop());

  Future<SendTicket> signTo(String to, {String chat = 'c1'}) async => (await outbound.enqueue(
    type: _typing,
    payload: <String, dynamic>{'chatId': chat},
    recipients: <String>[to],
    metadata: <String, dynamic>{'chatId': chat},
  )).values.single;

  Future<SendTicket> write(String to, {EventType type = TestEventTypes.directMessage}) async =>
      (await outbound.enqueue(type: type, payload: const <String, dynamic>{'text': 'synthetic'}, recipients: <String>[to])).values.single;

  List<String> wireOf(int request) => <String>[
    for (final OutboundEnvelope it in sent.sentBatches[request]) '${it.type} ${it.recipientAddr}',
  ];

  BatchResult failed(List<OutboundEnvelope> _) =>
      const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'no connection');

  group('sending', () {
    test('goes out without having been stored', () async {
      final SendTicket ticket = await signTo('r1');
      final String own = 'momentary ${ticket.eventId}';
      expect(tracker.getTicket(own), isNotNull);
      expect(store.outbound, isEmpty);
      await outbound.flush();
      expect(wireOf(0), <String>['chat_typing r1']);
      expect(store.writes, 0);
      expect(ticket.currentStatus, EventStatus.deliveredNoAck);
      expect(sent.sentBatches.single.single.eventId, ticket.eventId);
      expect(tracker.getTicket(own), isNull);
    });

    test('is sent once: a failed request is the end of it, and a message in the same request is tried again', () async {
      final SendTicket message = await write('r1');
      final SendTicket sign = await signTo('r2');
      sent.resultBuilder = failed;
      await outbound.flush();
      expect(wireOf(0), <String>['direct_message r1', 'chat_typing r2']);
      expect(sign.currentStatus, EventStatus.failed);
      expect(message.currentStatus, EventStatus.queued);
      sent.resultBuilder = null;
      await outbound.flush();
      await outbound.flush();
      expect(sent.sentBatches, hasLength(2));
      expect(wireOf(1), <String>['direct_message r1']);
    });

    test('one the transport puts off is dropped, and a message it puts off is not counted as tried or sent', () async {
      await write('r1');
      final SendTicket message = await write('r2');
      final SendTicket sign = await signTo('r3');
      sent.resultBuilder = (List<OutboundEnvelope> events) => BatchResult(
        serverTimestamp: 1,
        recipientResults: const <RecipientResult>[],
        success: true,
        eventResults: <EventResult>[
          for (final OutboundEnvelope it in events.skip(1)) EventResult(eventId: it.eventId, disposition: EventDisposition.deferred),
        ],
      );
      await outbound.flush();
      expect(sign.currentStatus, EventStatus.failed);
      expect(message.currentStatus, EventStatus.queued);
      expect(store.outbound.singleWhere((OutboundEntry it) => it.recipientAddr == 'r2').sendAttempts, 0);
      sent.resultBuilder = null;
      await outbound.flush();
      expect(wireOf(1), <String>['direct_message r2']);
    });

    test('does not pile up while a request hangs', () async {
      await signTo('r0');
      sent.gate = Completer<void>();
      final Future<void> hanging = outbound.flush();
      await sent.sendStarted.future;
      final List<SendTicket> tickets = <SendTicket>[for (int i = 0; i < 300; i++) await signTo('r${i % 20}')];
      // Already now, not only when they are taken out.
      expect(tickets.where((SendTicket it) => it.currentStatus == EventStatus.queued), hasLength(20));
      expect(store.outbound, isEmpty);
      sent.gate!.complete();
      await hanging;
      await outbound.flush();
      await outbound.flush();
      expect(sent.sentBatches, hasLength(2));
      expect(sent.sentBatches[1], hasLength(20));
    });

    test('never takes the room of a message', () async {
      await signTo('late');
      for (int i = 0; i < 101; i++) {
        await write('r$i');
      }
      await outbound.flush();
      expect(wireOf(0), hasLength(100));
      expect(wireOf(0), everyElement(startsWith('direct_message')));
      await outbound.flush();
      expect(wireOf(1), <String>['direct_message r100', 'chat_typing late']);
    });

    test('does not come after the message that was typed', () async {
      final SendTicket before = await signTo('r1');
      await signTo('r2');
      await write('r1');
      expect(before.currentStatus, EventStatus.cancelled);
      await signTo('r1');
      await outbound.flush();
      expect(wireOf(0), <String>['direct_message r1', 'chat_typing r2', 'chat_typing r1']);
    });

    test('stays when something else than a message goes to the same recipient', () async {
      await signTo('r1');
      await write('r1', type: TestEventTypes.seenMessage);
      await outbound.flush();
      expect(wireOf(0), <String>['seen_message r1', 'chat_typing r1']);
      expect(store.outbound, hasLength(1));
    });

    test('one that is being made during a stop, a pause, a clearing or a shutdown is not sent after it', () async {
      for (final void Function() how in <void Function()>[
        outbound.stop,
        () => unawaited(outbound.quiesceForSuspend(timeout: Duration.zero)),
        outbound.discardRunning,
        () => unawaited(outbound.shutdown()),
      ]) {
        final Completer<void> gate = codec.gate = Completer<void>();
        final Future<SendTicket> begun = signTo('r1');
        await Future<void>.delayed(const Duration(milliseconds: 5));
        expect(codec.waiting, 1);
        how();
        outbound.resumeFromSuspend();
        gate.complete();
        expect((await begun).currentStatus.isTerminal, isTrue);
        codec.gate = null;
        await outbound.flush();
      }
      expect(sent.sentBatches, isEmpty);
    });

    test('says when it was begun, so that a message written since is newer', () async {
      final Completer<void> gate = codec.gate = Completer<void>();
      final Future<SendTicket> begun = signTo('r1');
      await Future<void>.delayed(const Duration(milliseconds: 60));
      await write('r1');
      await Future<void>.delayed(const Duration(milliseconds: 60));
      gate.complete();
      await begun;
      await outbound.flush();
      expect(wireOf(0), <String>['direct_message r1', 'chat_typing r1']);
      expect(sent.sentBatches.single.last.timestamp, lessThan(sent.sentBatches.single.first.timestamp));
    });

    test('a stored event with the same id is not touched by it', () async {
      Future<SendTicket> supplied(EventType type) async =>
          (await outbound.enqueue(type: type, payload: const <String, dynamic>{}, recipients: <String>['r1'], eventId: 'x')).values.single;

      final SendTicket sign = await supplied(_typing);
      final SendTicket stored = await supplied(TestEventTypes.seenMessage);
      sent.resultBuilder = (List<OutboundEnvelope> events) => BatchResult(
        serverTimestamp: 1,
        recipientResults: const <RecipientResult>[],
        success: true,
        eventResults: <EventResult>[
          for (final OutboundEnvelope it in events) EventResult(eventId: it.eventId, disposition: EventDisposition.deferred),
        ],
      );
      await outbound.flush();
      expect(wireOf(0), <String>['seen_message r1']);
      expect(sign.currentStatus, EventStatus.cancelled);
      expect(stored.currentStatus, EventStatus.queued);
      expect(store.outbound.single.eventId, 'x');
      expect(store.outbound.single.sendAttempts, 0);
    });

    test('a request that is too large only with it leaves the message as if it had been alone', () async {
      final List<String> bodies = <String>[];
      final HttpBatchOutboundTransport http = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/batch'),
          registry: _registry,
          post: ({required Uri uri, required Map<String, String> headers, required String body, required Duration timeout}) async {
            bodies.add(body);
            return body.contains('"c1"')
                ? const HttpBatchPostResponse(statusCode: 413, body: '')
                : const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1}');
          },
        ),
      );
      final OutboundPipe pipe = OutboundPipe(
        store: store,
        transport: http,
        codecs: CodecRegistry(),
        statusTracker: tracker,
        clock: SystemClock(),
        registry: _registry,
      );
      addTearDown(pipe.dispose);
      Future<SendTicket> send(EventType type, Map<String, dynamic> metadata) async => (await pipe.enqueue(
        type: type,
        payload: const <String, dynamic>{},
        recipients: <String>['r1'],
        metadata: metadata,
      )).values.single;

      final SendTicket message = await send(TestEventTypes.seenMessage, const <String, dynamic>{});
      final SendTicket sign = await send(_typing, const <String, dynamic>{'chatId': 'c1'});
      await pipe.flush();
      expect(bodies, hasLength(2));
      expect(message.currentStatus, EventStatus.sent);
      expect(sign.currentStatus, EventStatus.failed);
      expect(http.effectiveMaxBodyBytes, kBatchApiMaxBodyBytes);
    });

    test('its ticket ends also when the shutdown did not wait for the request', () async {
      final SendTicket sign = await signTo('r1');
      sent.gate = Completer<void>();
      final Future<void> hanging = outbound.flush();
      await sent.sendStarted.future;
      await outbound.shutdown(grace: Duration.zero);
      expect(sign.currentStatus, EventStatus.sending);
      sent.gate!.complete();
      await hanging;
      expect(sign.currentStatus, EventStatus.deliveredNoAck);
    });

    test('only an acknowledgement and a type marked so are kept in memory', () async {
      for (final EventType type in <EventType>[TestEventTypes.directMessage, _online]) {
        await expectLater(
          outbound.enqueue(type: type, payload: const <String, dynamic>{}, recipients: <String>['r1'], momentary: true),
          throwsArgumentError,
        );
      }
      expect(store.outbound, isEmpty);
      await outbound.flush();
      expect(sent.sentBatches, isEmpty);
    });

    test('is not sent any more after a withdrawal, a clearing, a stop, a pause or a shutdown', () async {
      final List<SendTicket> tickets = <SendTicket>[];
      Future<void> gone(Future<void> Function(SendTicket ticket) how) async {
        final SendTicket ticket = await signTo('r1');
        tickets.add(ticket);
        await how(ticket);
        await outbound.flush();
      }

      await gone((SendTicket ticket) async => ticket.cancel());
      await gone((_) async => expect(await outbound.cancelPendingByMetadata('chatId', 'c1'), 1));
      await gone((_) async => outbound.discardRunning());
      await gone((_) async => outbound.stop());
      await gone((_) => outbound.quiesceForSuspend(timeout: Duration.zero));
      await gone((_) => outbound.shutdown());
      expect(sent.sentBatches, isEmpty);
      expect(<EventStatus>{for (final SendTicket it in tickets) it.currentStatus}, <EventStatus>{EventStatus.cancelled});
    });

    test('the tick sends it, and nothing asks the store to', () async {
      outbound.start();
      await Future<void>.delayed(const Duration(milliseconds: 700));
      await signTo('r1');
      await Future<void>.delayed(const Duration(milliseconds: 700));
      expect(sent.sentBatches, hasLength(1));
      expect(store.writes, 0);
    });
  });

  group('receiving', () {
    late MockInboundTransport socket;
    late InboundPipe inbound;
    late Dispatcher dispatcher;
    late List<String> handedOver;
    late List<List<String>> askedAbout;
    late bool isHostSilent;

    setUp(() {
      socket = MockInboundTransport();
      handedOver = <String>[];
      askedAbout = <List<String>>[];
      isHostSilent = false;
      dispatcher = Dispatcher();
      dispatcher.subscribe(EventChannel.presence).listen((Envelope e) => handedOver.add(e.id));
      dispatcher.subscribe(EventChannel.message).listen((Envelope e) => handedOver.add(e.id));
      inbound = InboundPipe(
        transport: socket,
        store: store,
        codecs: CodecRegistry()..register(_typing, codec),
        dispatcher: dispatcher,
        ackOutbound: outbound,
        clock: SystemClock(),
        registry: _registry,
        whichHandledElsewhere: (List<String> eventIds) async {
          askedAbout.add(eventIds);
          return isHostSilent ? throw StateError('not now') : const <String>{};
        },
      );
    });

    tearDown(() {
      inbound.dispose();
      socket.dispose();
    });

    Future<void> turn() => Future<void>.delayed(const Duration(milliseconds: 5));

    /// A pass, and the turn in which the listeners get what it handed over.
    Future<int> pass() async {
      final int picked = await inbound.processQueue();
      await turn();
      return picked;
    }

    /// Only what the test asks for runs a pass from here on; a message starts one by itself only 250 ms after the last one.
    Future<void> start() async {
      await inbound.start(processInterval: const Duration(hours: 1));
      await turn();
      await inbound.processQueue();
      store.writes = 0;
    }

    void receive(String id, {required int at, EventType type = _typing, String from = 's1', Map<String, dynamic>? payload}) => socket.emit(
      RawInboundEvent(
        id: id,
        name: type.wireValue,
        data: jsonEncode(payload ?? <String, dynamic>{'chatId': 'c1'}),
        senderAddr: from,
        timestamp: at,
      ),
    );

    List<String> acknowledged() => <String>[
      for (final List<OutboundEnvelope> batch in sent.sentBatches)
        for (final OutboundEnvelope it in batch)
          if (it.type == 'message_ack')
            ...(jsonDecode(it.encodedPayload) as Map<String, dynamic>)['acknowledgedEventUuids'] as List<dynamic>,
    ].cast<String>();

    test('is handed over and acknowledged without having been stored', () async {
      await start();
      receive('t1', at: 1000);
      receive('t2', at: 1001, from: 's2');
      await turn();
      expect(await pass(), 2);
      expect(handedOver, <String>['t1', 't2']);
      await outbound.flush();
      expect(acknowledged(), <String>['t1', 't2']);
      expect(sent.sentBatches, hasLength(1), reason: 'they share a request');
      expect(<String>[for (final RawInboundEvent it in socket.acceptedEvents) it.id], <String>['t1', 't2']);
      expect(store.writes, 0);
    });

    test('one that comes again is acknowledged again and not handed over', () async {
      await start();
      receive('t1', at: 1000);
      await turn();
      await pass();
      await outbound.flush();
      receive('t1', at: 1000);
      await turn();
      await pass();
      await outbound.flush();
      expect(handedOver, <String>['t1']);
      expect(acknowledged(), <String>['t1', 't1']);
      expect(store.writes, 0);
    });

    test('keeps its place among the messages', () async {
      await start();
      receive('t4', at: 1004);
      receive('m3', at: 1003, type: TestEventTypes.directMessage);
      receive('t2', at: 1002);
      receive('m1', at: 1001, type: TestEventTypes.directMessage);
      receive('t1', at: 1001);
      await turn();
      await pass();
      expect(handedOver, <String>['m1', 't1', 't2', 'm3', 't4']);
    });

    test('does not overtake a message that is still being stored', () async {
      await start();
      store.gate = Completer<void>();
      receive('m1', at: 1001, type: TestEventTypes.directMessage);
      await turn();
      receive('t2', at: 1002);
      await turn();
      await pass();
      expect(handedOver, isEmpty);
      store.gate!.complete();
      await turn();
      await pass();
      expect(handedOver, <String>['m1', 't2']);
    });

    test('waits with the messages that are left behind by a full pass', () async {
      await start();
      for (int i = 0; i < 101; i++) {
        store.inbound.add(InboundEntry(eventId: 'm$i', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 1000 + i));
      }
      receive('t', at: 2000);
      await turn();
      await pass();
      expect(handedOver, <String>[for (int i = 0; i < 100; i++) 'm$i']);
      await pass();
      expect(handedOver.skip(100), <String>['m100', 't']);
    });

    test('waits with the messages while the host cannot say what it already took, and is not asked about', () async {
      await start();
      isHostSilent = true;
      receive('m1', at: 1001, type: TestEventTypes.directMessage);
      receive('t2', at: 1002);
      receive('m3', at: 1003, type: TestEventTypes.directMessage);
      await turn();
      await pass();
      expect(handedOver, isEmpty);
      isHostSilent = false;
      await pass();
      expect(handedOver, <String>['m1', 't2', 'm3']);
      expect(askedAbout, <List<String>>[
        <String>['m1', 'm3'],
        <String>['m1', 'm3'],
      ]);
    });

    test('comes without the decode lease when nothing else waits, and waits for it with a message', () async {
      int asked = 0;
      bool isFree = false;
      final InboundPipe pipe = InboundPipe(
        transport: socket,
        store: store,
        codecs: CodecRegistry(),
        dispatcher: dispatcher,
        ackOutbound: outbound,
        clock: SystemClock(),
        registry: _registry,
        acquireDecodeLease: () async {
          asked++;
          return isFree ? () {} : null;
        },
      );
      addTearDown(pipe.dispose);
      await pipe.start(processInterval: const Duration(hours: 1));
      await turn();
      receive('t1', at: 1000);
      await turn();
      expect(await pipe.processQueue(), 1);
      await turn();
      expect((handedOver.single, asked), ('t1', 0));
      receive('m2', at: 1002, type: TestEventTypes.directMessage);
      receive('t3', at: 1003);
      await turn();
      await pipe.processQueue();
      await turn();
      expect(handedOver, <String>['t1']);
      isFree = true;
      await pipe.processQueue();
      await turn();
      expect(handedOver, <String>['t1', 'm2', 't3']);
    });

    test('alone, and still being read when a message comes: the next pass waits for it', () async {
      await start();
      final Completer<void> gate = codec.gate = Completer<void>();
      receive('t1', at: 1000);
      await turn();
      final Future<int> first = inbound.processQueue();
      await turn();
      expect(codec.waiting, 1);
      receive('m2', at: 1001, type: TestEventTypes.directMessage);
      await turn();
      final Future<int> second = inbound.processQueue();
      await turn();
      expect(handedOver, isEmpty);
      gate.complete();
      expect(await Future.wait(<Future<int>>[first, second]), <int>[1, 1]);
      await turn();
      expect(handedOver, <String>['t1', 'm2']);
    });

    // 100 fill a pass, so that nothing stored fits behind them.
    for (final int before in <int>[99, 100]) {
      test('waits with the message that no longer fits behind $before that were given back', () async {
        final Directory folder = await Directory.systemTemp.createTemp('momentary');
        addTearDown(() => folder.delete(recursive: true));
        final EventStoreSqlite real = await EventStoreSqlite.open(dbPath: '${folder.path}/e.db', clock: SystemClock(), registry: _registry);
        addTearDown(real.close);
        final InboundPipe pipe = InboundPipe(
          transport: socket,
          store: real,
          codecs: CodecRegistry(),
          dispatcher: dispatcher,
          ackOutbound: outbound,
          clock: SystemClock(),
          registry: _registry,
        );
        addTearDown(pipe.dispose);
        await pipe.start(processInterval: const Duration(hours: 1));
        await turn();
        await pipe.processQueue();
        await pipe.parkDecoded(<Envelope>[
          for (int i = 0; i < before; i++)
            Envelope(id: 'p$i', type: TestEventTypes.directMessage, payload: const <String, dynamic>{}, sender: 's1', timestamp: 1000 + i),
        ]);
        for (int i = 1; i < 3; i++) {
          await real.storeInbound(
            InboundEntry(eventId: 'm$i', eventName: 'direct_message', rawData: '{}', senderAddr: 's1', timestamp: 2000 + i),
          );
        }
        receive('t', at: 2003);
        await turn();
        expect(handedOver, isEmpty);
        await pipe.processQueue();
        await turn();
        final List<String> givenBack = <String>[for (int i = 0; i < before; i++) 'p$i'];
        expect(handedOver, <String>[...givenBack, if (before == 99) 'm1']);
        await pipe.processQueue();
        await turn();
        expect(handedOver, <String>[...givenBack, 'm1', 'm2', 't']);
      });
    }

    test('is let go when the pipe stops, halts or is cleared', () async {
      await start();
      int at = 1000;
      for (final void Function() how in <void Function()>[inbound.discardRunning, inbound.haltForSuspend, inbound.stop]) {
        receive('t$at', at: at++);
        await turn();
        how();
        await inbound.start(processInterval: const Duration(hours: 1));
        await turn();
        await pass();
      }
      expect(handedOver, isEmpty);
    });

    test('goes before a newer message of the same sender, though an older one is still being stored', () async {
      await start();
      store.gate = Completer<void>();
      receive('m1', at: 1001, type: TestEventTypes.directMessage);
      await turn();
      final Completer<void> gate = store.gate!;
      store.gate = null;
      receive('t2', at: 1002);
      receive('m3', at: 1003, type: TestEventTypes.directMessage);
      await turn();
      await pass();
      expect(handedOver, <String>['t2', 'm3']);
      gate.complete();
      await turn();
      await pass();
      expect(handedOver, <String>['t2', 'm3', 'm1']);
    });

    test('one that is being read when the pipe stops, halts, pauses, is cleared or shuts down is not handed over', () async {
      await start();
      int at = 1000;
      for (final FutureOr<void> Function() how in <FutureOr<void> Function()>[
        inbound.discardRunning,
        inbound.haltForSuspend,
        inbound.stop,
        // A pause during a call stops nothing else.
        () => unawaited(inbound.drainForSuspend(timeout: Duration.zero)),
        () => unawaited(inbound.shutdown()),
      ]) {
        final Completer<void> gate = codec.gate = Completer<void>();
        receive('t$at', at: at++);
        await turn();
        final Future<int> running = inbound.processQueue();
        await turn();
        expect(codec.waiting, 1);
        how();
        // It runs again before that one has been read.
        final Future<void> again = inbound.start(processInterval: const Duration(hours: 1));
        await turn();
        gate.complete();
        await running;
        await again;
        codec.gate = null;
        await turn();
        await pass();
      }
      expect(handedOver, isEmpty);
    });

    test('one that arrives while the pipe is stopped or halted is not kept', () async {
      await start();
      inbound.haltForSuspend();
      receive('t1', at: 1000);
      await turn();
      await inbound.start(processInterval: const Duration(hours: 1));
      await turn();
      await pass();
      expect(handedOver, isEmpty);
    });

    test('a real store is not written to, on neither way', () async {
      final Directory folder = await Directory.systemTemp.createTemp('momentary');
      addTearDown(() => folder.delete(recursive: true));
      final EventStoreSqlite real = await EventStoreSqlite.open(dbPath: '${folder.path}/e.db', clock: SystemClock(), registry: _registry);
      addTearDown(real.close);
      // SQLite tells a second connection when another one has written.
      final sqlite.Database look = sqlite.sqlite3.open('${folder.path}/e.db', mode: sqlite.OpenMode.readOnly);
      addTearDown(look.dispose);
      int writes() => look.select('PRAGMA data_version').single.values.single! as int;
      final OutboundPipe out = OutboundPipe(
        store: real,
        transport: sent,
        codecs: CodecRegistry(),
        statusTracker: tracker,
        clock: SystemClock(),
        registry: _registry,
      );
      addTearDown(out.dispose);
      final InboundPipe into = InboundPipe(
        transport: socket,
        store: real,
        codecs: CodecRegistry(),
        dispatcher: Dispatcher(),
        ackOutbound: out,
        clock: SystemClock(),
        registry: _registry,
      );
      addTearDown(into.dispose);
      Future<void> settle() async {
        await turn();
        await into.processQueue();
        await out.flush();
        await into.processQueue();
      }

      await into.start(processInterval: const Duration(hours: 1));
      await settle();
      final int before = writes();
      final SendTicket sign = (await out.enqueue(
        type: _typing,
        payload: const <String, dynamic>{},
        recipients: <String>['s1'],
      )).values.single;
      receive('t1', at: 1000);
      await settle();
      receive(
        'a1',
        at: 1001,
        type: EventType.commPipeAck,
        payload: <String, dynamic>{
          'acknowledgedEventUuids': <String>[sign.eventId],
        },
      );
      await settle();
      expect(sent.sentBatches.expand((List<OutboundEnvelope> it) => it).map((OutboundEnvelope it) => it.type), <String>[
        'chat_typing',
        'message_ack',
      ]);
      expect(writes(), before);
      receive('m1', at: 1002, type: TestEventTypes.directMessage);
      await settle();
      expect(writes(), greaterThan(before));
    });

    test('the acknowledgement of a stored event counts, although one that was not stored had its id', () async {
      await start();
      Future<SendTicket> supplied(EventType type) async =>
          (await outbound.enqueue(type: type, payload: const <String, dynamic>{}, recipients: <String>['s1'], eventId: 'x')).values.single;
      await supplied(_typing);
      await outbound.flush();
      final SendTicket stored = await supplied(TestEventTypes.seenMessage);
      await outbound.flush();
      receive(
        'a1',
        at: 1000,
        type: EventType.commPipeAck,
        payload: <String, dynamic>{
          'acknowledgedEventUuids': <String>['x'],
        },
      );
      await turn();
      await pass();
      expect(stored.currentStatus, EventStatus.delivered);
    });

    test('is not stored either when the host gives back what it could not handle', () async {
      final _ParkingStore parking = _ParkingStore();
      final InboundPipe leaving = InboundPipe(
        transport: socket,
        store: parking,
        codecs: CodecRegistry(),
        dispatcher: Dispatcher(),
        ackOutbound: outbound,
        clock: SystemClock(),
        registry: _registry,
      );
      addTearDown(leaving.dispose);
      Envelope handed(String id, EventType type) =>
          Envelope(id: id, type: type, payload: const <String, dynamic>{}, sender: 's1', timestamp: 1000);
      expect(await leaving.parkDecoded(<Envelope>[handed('t1', _typing), handed('m1', TestEventTypes.directMessage)]), 1);
      expect(await leaving.parkDecoded(<Envelope>[handed('t2', _typing)]), 0);
      expect(parking.parked, <String>['m1']);
    });

    test('its acknowledgement is not stored, the one of a message still settles that', () async {
      await start();
      final SendTicket sign = await signTo('s1');
      final SendTicket message = await write('s1', type: TestEventTypes.seenMessage);
      await outbound.flush();
      expect(message.currentStatus, EventStatus.sent);
      store.writes = 0;
      receive(
        'a1',
        at: 1000,
        type: EventType.commPipeAck,
        payload: <String, dynamic>{
          'acknowledgedEventUuids': <String>[sign.eventId],
        },
      );
      await turn();
      expect(store.writes, 0);
      expect(store.inbound, isEmpty);
      receive(
        'a2',
        at: 1001,
        type: EventType.commPipeAck,
        payload: <String, dynamic>{
          'acknowledgedEventUuids': <String>[sign.eventId, message.eventId],
        },
      );
      await turn();
      await pass();
      expect(message.currentStatus, EventStatus.delivered);
      expect(store.outbound, isEmpty);
    });

    test('another event of the same channel is stored as ever', () async {
      await start();
      receive('p1', at: 1000, type: _online);
      await turn();
      expect(store.inbound.single.eventId, 'p1');
      await pass();
      expect(handedOver, <String>['p1']);
    });
  });
}

/// Writes and reads as ever, once [gate] lets it.
class _SlowCodec extends PassthroughCodec {
  Completer<void>? gate;
  int waiting = 0;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async {
    waiting++;
    await gate?.future;
    waiting--;
    return super.encode(payload, recipientId: recipientId, type: type);
  }

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    waiting++;
    await gate?.future;
    waiting--;
    return super.decode(encodedPayload, senderId: senderId, type: type, encryptionType: encryptionType);
  }
}

/// Takes back what the host could not handle.
class _ParkingStore extends InMemoryEventStore implements DecodedInboundParkingStore {
  final List<String> parked = <String>[];

  @override
  Future<int> parkDecodedInbound(List<ParkedInboundEntry> entries) async {
    parked.addAll(<String>[for (final ParkedInboundEntry it in entries) it.eventId]);
    return entries.length;
  }

  @override
  dynamic noSuchMethod(Invocation invocation) => throw UnimplementedError('${invocation.memberName}');
}

/// Counts what is written, and gives the rows back in the order of the SQLite store.
class _Store extends InMemoryEventStore {
  int writes = 0;
  Completer<void>? gate;

  @override
  Future<void> enqueue(OutboundEntry entry) {
    writes++;
    return super.enqueue(entry);
  }

  @override
  Future<void> removeCompleted(List<String> eventIds) {
    writes++;
    return super.removeCompleted(eventIds);
  }

  @override
  Future<void> storeInbound(InboundEntry entry) async {
    writes++;
    await gate?.future;
    return super.storeInbound(entry);
  }

  @override
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs}) async {
    final List<InboundEntry> all = await super.getPendingInbound(limit: 1 << 30, nowMs: nowMs);
    all.sort((InboundEntry a, InboundEntry b) => a.timestamp.compareTo(b.timestamp));
    return all.take(limit).toList();
  }
}
