import 'dart:async';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:comm_pipe/src/store/impl/file_sync.dart' show syncFileForTest;
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

import '../fixtures/test_event_types.dart';
import '../helpers.dart';

/// AM-5689 — the host keeps the events in a file of its own. That has to be on the storage device before this store's note that they
/// are done with.
void main() {
  late String path;
  late List<String> steps;
  late Future<void> Function() host;
  late EventStoreSqlite store;

  Future<EventStoreSqlite> open({bool hasHost = true}) => EventStoreSqlite.open(
    dbPath: path,
    clock: SystemClock(),
    registry: kTestEventTypeRegistry,
    beforeWriteThrough: hasHost
        ? () async {
            steps.add('host');
            await host();
          }
        : null,
  );

  setUp(() async {
    final Directory folder = Directory.systemTemp.createTempSync('comm_pipe_host_');
    addTearDown(() => folder.deleteSync(recursive: true));
    path = '${folder.path}/events.db';
    steps = <String>[];
    host = () async {};
    syncFileForTest = (_) async => steps.add('store');
    addTearDown(() => syncFileForTest = null);
    store = await open();
    addTearDown(() => store.close());
  });

  test('the host comes first, and without it the store stays where it is', () async {
    await store.writeThrough();
    expect(steps, <String>['host', 'store']);
    steps.clear();
    host = () async => throw StateError('full');
    await expectLater(store.writeThrough(), throwsStateError);
    expect(steps, <String>['host']);
  });

  test('a checkpoint waits for nobody', () async {
    host = () => Completer<void>().future;
    await store.checkpoint();
    await store.checkpoint(truncate: true);
    expect(steps, isEmpty);
  });

  test('host and store have one patience and three tries together', () async {
    host = () => Completer<void>().future;
    final MockOutboundTransport transport = MockOutboundTransport();
    final OutboundPipe pipe = OutboundPipe(
      store: store,
      transport: transport,
      codecs: CodecRegistry()..register(EventType.commPipeAck, const PassthroughCodec()),
      statusTracker: StatusTracker(),
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
      batchInterval: const Duration(hours: 1),
      writeThroughPatience: const Duration(milliseconds: 50),
    );
    addTearDown(pipe.dispose);
    await pipe.enqueue(
      type: EventType.commPipeAck,
      payload: const AckMessage(acknowledgedEventUuids: <String>['a']).toMap(),
      recipients: <String>['anna'],
    );
    final Stopwatch watch = Stopwatch()..start();
    await pipe.flush();
    await pipe.flush();
    expect(transport.sentBatches, isEmpty);
    await pipe.flush();
    expect(transport.sentBatches, hasLength(1));
    expect(watch.elapsedMilliseconds, lessThan(1000));
    expect(steps, <String>['host'], reason: 'while it hangs nothing else is begun');
  });

  group('a second after a confirmation', () {
    void run(String name, void Function(FakeAsync clock) body) => test(name, () => fakeAsync(body));

    void confirm(FakeAsync clock, String eventId) {
      unawaited(store.markCommitted(eventId));
      clock.flushMicrotasks();
    }

    run('both are written through, once for all that came by then', (FakeAsync clock) {
      confirm(clock, 'a');
      clock.elapse(const Duration(milliseconds: 900));
      confirm(clock, 'b');
      expect(steps, isEmpty);
      clock.elapse(const Duration(milliseconds: 100));
      expect(steps, <String>['host', 'store']);
      clock.elapse(const Duration(minutes: 1));
      expect(steps, hasLength(2), reason: 'nothing was confirmed since');
      confirm(clock, 'c');
      clock.elapse(const Duration(seconds: 1));
      expect(steps, hasLength(4));
    });

    run('the same after the checked way', (FakeAsync clock) {
      unawaited(store.settleInboundQueueDurably('nobody knows it'));
      clock.elapse(const Duration(seconds: 2));
      expect(steps, isEmpty, reason: 'nothing was confirmed');
      unawaited(store.recordProcessed('a'));
      unawaited(store.settleInboundQueueDurably('a'));
      clock.elapse(const Duration(seconds: 1));
      expect(steps, <String>['host', 'store']);
    });

    run('while one hangs no other begins; what came meanwhile follows it', (FakeAsync clock) {
      final Completer<void> hanging = Completer<void>();
      host = () => hanging.future;
      confirm(clock, 'a');
      clock.elapse(const Duration(seconds: 1));
      confirm(clock, 'b');
      clock.elapse(const Duration(seconds: 10));
      expect(steps, <String>['host']);
      hanging.complete();
      clock.elapse(const Duration(seconds: 1));
      expect(steps, <String>['host', 'store', 'host', 'store']);
    });

    run('one that fails is left to the next', (FakeAsync clock) {
      host = () async => throw StateError('full');
      confirm(clock, 'a');
      clock.elapse(const Duration(seconds: 30));
      expect(steps, <String>['host']);
      host = () async {};
      confirm(clock, 'b');
      clock.elapse(const Duration(seconds: 1));
      expect(steps, <String>['host', 'host', 'store']);
    });

    run('nothing once the host is paused, or the store is closed', (FakeAsync clock) {
      confirm(clock, 'a');
      unawaited(store.configureAutoReclaim(enabled: false));
      expect(clock.pendingTimers, isEmpty);
      confirm(clock, 'b');
      store.close();
      expect(clock.pendingTimers, isEmpty);
      clock.elapse(const Duration(minutes: 1));
      expect(steps, isEmpty);
    });
  });

  test('without a host nothing is written through after a confirmation', () async {
    store.close();
    store = await open(hasHost: false);
    fakeAsync((FakeAsync clock) {
      unawaited(store.markCommitted('a'));
      expect(clock.pendingTimers, isEmpty);
    });
    await store.writeThrough();
    expect(steps, <String>['store']);
  });
}
