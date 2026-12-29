import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-5689 — what is acknowledged is on the storage device first.
void main() {
  test('stopped after any step, each text is there after the next start', () async {
    const List<String> texts = <String>['t1', 't2', 't3', 't4', 't5', 't6'];
    final _Device device = _Device(_Server(<String>{...texts}));
    await device.run();
    expect(device.host.saved, texts.toSet());
    expect(device.server.kept, isEmpty, reason: 'all are acknowledged');
    expect(device.store.inbound, isEmpty, reason: 'and none is left');
    expect(device.stops, hasLength(greaterThan(30)));

    final List<String> lost = <String>[];
    await Future.wait(<Future<void>>[
      for (final _Left left in device.stops)
        () async {
          final _Device again = _Device(
            _Server(<String>{...left.server}),
            store: _Store.of(left.store),
            host: _Host(<String>{...left.host}),
          );
          await again.run();
          final Set<String> missing = texts.toSet().difference(again.host.saved);
          if (missing.isNotEmpty) lost.add('${left.at}: $missing');
        }(),
    ]);
    expect(lost, isEmpty);
  });

  group('the first acknowledgement leaves at the first tick, with the real file:', () {
    late String path;
    late EventStoreSqlite store;

    Future<EventStoreSqlite> open() => EventStoreSqlite.open(dbPath: path, clock: SystemClock(), registry: kTestEventTypeRegistry);

    setUp(() async {
      final Directory folder = Directory.systemTemp.createTempSync('comm_pipe_first_');
      addTearDown(() => folder.deleteSync(recursive: true));
      path = '${folder.path}/events.db';
      store = await open();
      addTearDown(() => store.close());
    });

    /// One event comes in and is acknowledged; then [before] happens, and the first tick.
    Future<void> firstTick({FutureOr<void> Function()? before}) async {
      final MockOutboundTransport transport = MockOutboundTransport();
      final List<String> lines = <String>[];
      final OutboundPipe pipe = OutboundPipe(
        store: store,
        transport: transport,
        codecs: CodecRegistry()..register(EventType.commPipeAck, const PassthroughCodec()),
        statusTracker: StatusTracker(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
        batchInterval: const Duration(milliseconds: 20),
        onLog: (LogLevel level, String message) => lines.add(message),
      );
      addTearDown(pipe.dispose);
      await store.recordProcessed('event');
      await pipe.enqueue(
        type: EventType.commPipeAck,
        payload: const AckMessage(acknowledgedEventUuids: <String>['event']).toMap(),
        recipients: <String>['anna'],
      );
      await before?.call();
      pipe.start();
      await transport.sendStarted.future.timeout(const Duration(seconds: 10));
      expect(transport.sentBatches, hasLength(1));
      expect(lines.where((String line) => line.contains('written through')), isEmpty);
    }

    test('a new store', firstTick);

    test('one that was opened again', () async {
      store.close();
      store = await open();
      await firstTick();
    });

    test('one whose commits have just been put into the main file', () => firstTick(before: () => store.checkpoint(truncate: true)));

    test('the same, by another process', () async {
      await firstTick(
        before: () {
          final sqlite.Database other = sqlite.sqlite3.open(path);
          expect(other.select('PRAGMA wal_checkpoint(TRUNCATE)').single.values.first, 0, reason: 'it got through');
          other.dispose();
          expect(File('$path-wal').lengthSync(), 0);
        },
      );
    });
  });

  group('a request with acknowledgements', () {
    late _Store store;
    late MockOutboundTransport transport;
    late OutboundPipe pipe;
    late List<String> lines;

    setUp(() {
      store = _Store(InMemoryEventStore());
      transport = MockOutboundTransport();
      lines = <String>[];
      pipe = OutboundPipe(
        store: store,
        transport: transport,
        codecs: CodecRegistry()..register(EventType.commPipeAck, const PassthroughCodec()),
        statusTracker: StatusTracker(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
        batchInterval: const Duration(hours: 1),
        writeThroughPatience: const Duration(milliseconds: 50),
        onLog: (LogLevel level, String message) {
          if (level == LogLevel.warn) lines.add(message);
        },
      );
      addTearDown(pipe.dispose);
    });

    Future<Map<String, SendTicket>> ack(String of) => pipe.enqueue(
      type: EventType.commPipeAck,
      payload: AckMessage(acknowledgedEventUuids: <String>[of]).toMap(),
      recipients: <String>['anna'],
    );
    Future<void> other() =>
        pipe.enqueue(type: TestEventTypes.incomingCall, payload: <String, dynamic>{'id': 'x'}, recipients: <String>['anna']);
    List<String> sent() => <String>[
      for (final List<OutboundEnvelope> batch in transport.sentBatches) batch.map((OutboundEnvelope e) => e.type).join('+'),
    ];

    test('leaves after the store is written through; one without asks for nothing', () async {
      await other();
      await pipe.flush();
      expect(store.writeThroughs, 0);
      await ack('a');
      transport.resultBuilder = (_) {
        expect(store.writeThroughs, 1);
        return const BatchResult(serverTimestamp: 1, recipientResults: <RecipientResult>[], success: true);
      };
      await pipe.flush();
      expect(store.writeThroughs, 1);
      expect(sent(), hasLength(2));
    });

    test('that cannot be written through waits, and holds nothing else up', () async {
      store.isBroken = true;
      final SendTicket ticket = (await ack('a')).values.single;
      await other();
      await pipe.flush();
      expect(ticket.currentStatus, EventStatus.queued);
      expect(sent(), <String>[TestEventTypes.incomingCall.wireValue]);
      store.isBroken = false;
      await pipe.flush();
      expect(sent().last, EventType.commPipeAck.wireValue);
      expect(lines, isEmpty);
    });

    test('waits for one that hangs once, begins no other meanwhile, and then goes all the same', () async {
      final Completer<void> hanging = store.hanging = Completer<void>();
      await ack('a');
      final Stopwatch watch = Stopwatch()..start();
      await pipe.flush();
      expect(sent(), isEmpty);
      await pipe.flush();
      await pipe.flush();
      expect(sent(), hasLength(1));
      await ack('b');
      await pipe.flush();
      expect(sent(), hasLength(2));
      expect(store.asked, 1);
      expect(watch.elapsedMilliseconds, lessThan(1000));

      hanging.complete();
      store.hanging = null;
      await Future<void>.delayed(const Duration(milliseconds: 10));
      await ack('c');
      await pipe.flush();
      expect(store.asked, 2);
      expect(sent(), hasLength(3));
    });

    test('that is wiped meanwhile is not queued again', () async {
      final Completer<void> hanging = store.hanging = Completer<void>();
      final SendTicket ticket = (await ack('a')).values.single;
      final Future<void> request = pipe.flush();
      await Future<void>.delayed(const Duration(milliseconds: 10));
      pipe.discardRunning();
      await store.clear();
      hanging.completeError(StateError('closed'));
      await request;
      expect(ticket.currentStatus, EventStatus.failed);
      expect(sent(), isEmpty);
    });

    test('goes all the same after the third failure in a row, and says so once', () async {
      store.isBroken = true;
      await ack('a');
      await pipe.flush();
      await pipe.flush();
      expect(sent(), isEmpty);
      await pipe.flush();
      expect(sent(), hasLength(1));
      await ack('b');
      await pipe.flush();
      expect(sent(), hasLength(2));
      expect(lines, hasLength(1));
      expect(lines.single, isNot(contains('secret')));

      store.isBroken = false;
      await ack('c');
      await pipe.flush();
      store.isBroken = true;
      await ack('d');
      await pipe.flush();
      expect(sent(), hasLength(3), reason: 'it counts from the start again');
    });
  });
}

typedef _Left = ({String at, InMemoryEventStore store, Set<String> host, Set<String> server});

/// Keeps each text until it is acknowledged.
class _Server {
  _Server(this.kept);
  final Set<String> kept;
}

class _Host {
  _Host([Set<String>? there]) : saved = there ?? <String>{} {
    flushed = <String>{...saved};
  }

  final Set<String> saved;
  late Set<String> flushed;
}

/// Knows what was written through and what was not.
class _Store extends InMemoryEventStore implements WriteThroughEventStore {
  _Store(this.safe);

  factory _Store.of(InMemoryEventStore left) {
    final _Store store = _Store(left);
    store.outbound.addAll(left.outbound);
    store.inbound.addAll(left.inbound);
    for (final String id in left.processedIds) {
      unawaited(store.recordProcessed(id));
    }
    return store;
  }

  InMemoryEventStore safe;
  int writeThroughs = 0;
  int asked = 0;
  bool isBroken = false;
  Completer<void>? hanging;
  void Function(String at) note = (_) {};

  @override
  Future<void> writeThrough() async {
    asked++;
    await hanging?.future;
    if (isBroken) throw StateError('secret');
    writeThroughs++;
    safe = copy();
    note('store written through');
  }

  @override
  Future<void> endWriteThrough() async {}

  Future<T> _noted<T>(String at, Future<T> write) async {
    final T result = await write;
    note(at);
    return result;
  }

  @override
  Future<void> storeInbound(InboundEntry entry) => _noted('stored', super.storeInbound(entry));
  @override
  Future<void> recordProcessed(String eventUuid) => _noted('noted as handled', super.recordProcessed(eventUuid));
  @override
  Future<void> markCommitted(String eventId) => _noted('let go', super.markCommitted(eventId));
  @override
  Future<int> deleteDispatched() => _noted('swept', super.deleteDispatched());
  @override
  Future<void> enqueue(OutboundEntry entry) => _noted('acknowledgement stored', super.enqueue(entry));
}

/// A server, a pipe on its store, and a host with a database of its own.
class _Device {
  _Device(this.server, {_Store? store, _Host? host}) : store = store ?? _Store(InMemoryEventStore()), host = host ?? _Host();

  final _Server server;
  final _Store store;
  final _Host host;

  /// What would be left at each moment.
  final List<_Left> stops = <_Left>[];

  void _note(String at) => stops.add((at: at, store: store.safe.copy(), host: <String>{...host.flushed}, server: <String>{...server.kept}));

  Future<void> run() async {
    store.note = _note;
    final MockInboundTransport inbound = MockInboundTransport();
    final MockOutboundTransport outbound = MockOutboundTransport()
      ..resultBuilder = (List<OutboundEnvelope> batch) {
        for (final OutboundEnvelope envelope in batch) {
          final Map<String, dynamic> payload = jsonDecode(envelope.encodedPayload) as Map<String, dynamic>;
          server.kept.removeAll(AckMessage.fromMap(payload).acknowledgedEventUuids);
        }
        _note('acknowledged');
        return const BatchResult(serverTimestamp: 1, recipientResults: <RecipientResult>[], success: true);
      };
    final CodecRegistry codecs = CodecRegistry()..register(EventType.commPipeAck, const PassthroughCodec());
    final OutboundPipe ack = OutboundPipe(
      store: store,
      transport: outbound,
      codecs: codecs,
      statusTracker: StatusTracker(),
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
      batchInterval: const Duration(milliseconds: 20),
    )..start();
    final Dispatcher dispatcher = Dispatcher();
    final InboundPipe pipe = InboundPipe(
      transport: inbound,
      store: store,
      codecs: codecs,
      dispatcher: dispatcher,
      ackOutbound: ack,
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
      awaitInboundCommit: (EventType _) => true,
      arrivalGap: const Duration(milliseconds: 20),
      handOverGrace: const Duration(milliseconds: 60),
    );
    // It confirms what it has saved once that is on the storage device.
    final Set<String> unconfirmed = <String>{};
    final Timer confirming = Timer.periodic(const Duration(milliseconds: 25), (_) async {
      final List<String> now = unconfirmed.toList();
      unconfirmed.clear();
      if (now.isEmpty) return;
      final Set<String> there = <String>{...host.saved};
      await Future<void>.delayed(const Duration(milliseconds: 2));
      host.flushed = there;
      _note('host written through');
      for (final String id in now) {
        await pipe.confirmCommitted(id);
        _note('confirmed');
      }
    });
    dispatcher.subscribe(EventChannel.message).listen((Envelope envelope) async {
      await Future<void>.delayed(const Duration(milliseconds: 1));
      host.saved.add(envelope.id);
      _note('saved');
      unconfirmed.add(envelope.id);
    });
    await pipe.start(processInterval: const Duration(milliseconds: 20));
    for (final String id in <String>[...server.kept]) {
      inbound.emit(RawInboundEvent(id: id, name: 'direct_message', data: '{"text":"$id"}', senderAddr: 'anna', timestamp: 1000));
      await Future<void>.delayed(const Duration(milliseconds: 15));
    }
    await Future<void>.delayed(const Duration(milliseconds: 150));
    await Future<void>.delayed(const Duration(milliseconds: 250));
    confirming.cancel();
    await pipe.shutdown(grace: const Duration(milliseconds: 100));
    await ack.shutdown(grace: const Duration(milliseconds: 100));
    _note('ended');
  }
}
