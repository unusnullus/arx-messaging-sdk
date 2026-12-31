import 'dart:async';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:get_it/get_it.dart';
// ignore: depend_on_referenced_packages
import 'package:signal_crypto/signal_crypto.dart' show KeyDbSuspendOutcome, SignalKeyDatabase, SqliteProtocolStore;
// ignore: depend_on_referenced_packages
import 'package:signal_crypto/signal_crypto_stores.dart' show WriteThroughProtocolStore;
// ignore: depend_on_referenced_packages
import 'package:signal_crypto/testing.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart';
// ignore: depend_on_referenced_packages
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import '../fakes/transport_fakes.dart';
import '../fixtures/test_event_types.dart';

/// AM-5305 — both ways to build a messenger write its key store through before a batch leaves.
void main() {
  setUpAll(ensureSignalRustLoaded);
  late Directory dir;
  late EventStore events;
  late List<String> timeline;

  setUp(() async {
    dir = Directory.systemTemp.createTempSync('sending_state_');
    events = await EventStoreSqlite.open(dbPath: '${dir.path}/queue.db', clock: SystemClock(), registry: kTestEventTypeRegistry);
    timeline = <String>[];
  });
  // Windows deletes no file that is still open.
  tearDown(() {
    events.close();
    dir.deleteSync(recursive: true);
  });

  final Map<String, Future<SecureMessenger> Function()> ways = <String, Future<SecureMessenger> Function()>{
    'SecureMessengerDI': () async {
      final GetIt locator = GetIt.asNewInstance();
      addTearDown(locator.reset);
      await SecureMessengerDI.register(
        locator,
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: _Outbound(timeline),
        eventStore: events,
        protocolStore: _Store(timeline),
        fetchPreKeys: (String _) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload _) async {},
      );
      return locator<SecureMessenger>();
    },
    'SecureMessengerFactory': () => SecureMessengerFactory.create(
      appEventTypeRegistry: kTestEventTypeRegistry,
      inboundTransport: FakeInboundTransport(),
      outboundTransport: _Outbound(timeline),
      eventStore: events,
      protocolStore: _Store(timeline),
      fetchPreKeys: (String _) async => throw UnimplementedError(),
      uploadPreKeys: (PreKeyBatchPayload _) async {},
    ),
  };
  for (final MapEntry<String, Future<SecureMessenger> Function()> way in ways.entries) {
    test(way.key, () async {
      final SecureMessenger messenger = await way.value();
      await events.enqueue(_sealed);
      await messenger.flush();
      expect(timeline, <String>['written through', 'sent']);
      messenger.dispose();
    });
  }

  test('SecureMessengerFactory: a write that fails is in the log of the outbound pipe', () async {
    final List<LogLevel> logged = <LogLevel>[];
    final SecureMessenger messenger = await SecureMessengerFactory.create(
      appEventTypeRegistry: kTestEventTypeRegistry,
      inboundTransport: FakeInboundTransport(),
      outboundTransport: _Outbound(timeline),
      eventStore: events,
      protocolStore: _Store(timeline, isFull: true),
      fetchPreKeys: (String _) async => throw UnimplementedError(),
      uploadPreKeys: (PreKeyBatchPayload _) async {},
      config: SecureMessengerConfig(
        logConfig: SecureMessengerLogConfig(commPipeOutbound: ComponentLogConfig(onLog: (LogLevel level, String _) => logged.add(level))),
      ),
    );
    await events.enqueue(_sealed);
    await messenger.flush();
    expect(timeline, <String>['sent']);
    expect(logged, contains(LogLevel.warn));
    messenger.dispose();
  });

  test('a push handler that readies the key stores for a pause itself does not wait behind the write of a batch', () async {
    final SignalKeyDatabase keys = await SignalKeyDatabase.open('${dir.path}/signal_keys.db');
    final _WatchedStore store = _WatchedStore(keys);
    final SecureMessenger messenger = await SecureMessengerFactory.create(
      appEventTypeRegistry: kTestEventTypeRegistry,
      inboundTransport: FakeInboundTransport(),
      outboundTransport: _Outbound(timeline),
      eventStore: events,
      protocolStore: store,
      fetchPreKeys: (String _) async => throw UnimplementedError(),
      uploadPreKeys: (PreKeyBatchPayload _) async {},
    );
    await events.enqueue(_sealed);
    final sqlite.Database holder = sqlite.sqlite3.open('${dir.path}/signal_keys.db')..execute('BEGIN IMMEDIATE');
    final Future<void> flush = messenger.flush();
    await store.writeBegan;

    final KeyDbSuspendOutcome held = await SignalKeyDatabase.quiesceAllForSuspend();
    final bool wasWriting = store.isWriting;
    holder
      ..execute('ROLLBACK')
      ..dispose();
    await flush;
    messenger.dispose();
    await keys.close();
    expect(wasWriting, isTrue, reason: 'the pause was through while the write of the batch still waited for the lock');
    expect(held.checkpointed, isFalse);
  });

  test('a pause gives up soon on a writer that is busy', () {
    // The tests around this one prove that the pause is through first, not how long it took.
    expect(SignalKeyDatabase.writerTimeout, lessThanOrEqualTo(const Duration(seconds: 1)));
  });

  for (final bool isInCall in <bool>[false, true]) {
    test('a pause does not wait behind a key store somebody else holds${isInCall ? ', in a call neither' : ''}', () async {
      final SignalKeyDatabase keys = await SignalKeyDatabase.open('${dir.path}/signal_keys.db');
      final SignalKeyDatabase others = await SignalKeyDatabase.open('${dir.path}/signal_keys_of_another.db');
      await SignalKeyDatabase.resumeAllFromSuspend();
      final _WatchedStore store = _WatchedStore(keys);
      final SecureMessenger messenger = await SecureMessengerFactory.create(
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: _Outbound(timeline),
        eventStore: events,
        protocolStore: store,
        fetchPreKeys: (String _) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload _) async {},
      );
      await events.enqueue(_sealed);
      final sqlite.Database holder = sqlite.sqlite3.open('${dir.path}/signal_keys.db')..execute('BEGIN IMMEDIATE');

      final Future<void> flush = messenger.flush();
      await store.writeBegan;
      const Duration drainTimeout = Duration(milliseconds: 200);
      Future<SecureMessengerSuspendOutcome> pause() => messenger.quiesceForSuspend(stopTransports: !isInCall, drainTimeout: drainTimeout);
      final List<Duration> timers = <Duration>[];
      final SecureMessengerSuspendOutcome held = await runZoned(
        pause,
        zoneSpecification: ZoneSpecification(
          createTimer: (Zone self, ZoneDelegate parent, Zone zone, Duration duration, void Function() callback) {
            timers.add(duration);
            return parent.createTimer(zone, duration, callback);
          },
        ),
      );
      expect(store.isWriting, isTrue, reason: 'the pause is through while the write of the batch still waits for the lock');
      expect(held.keyDbCheckpointed, isFalse);
      expect(await others.debugReadWalAutocheckpoint(), 0, reason: 'the other store is ready for the pause');

      holder
        ..execute('ROLLBACK')
        ..dispose();
      await flush;
      expect(timeline, <String>['sent']);
      expect(await keys.debugReadWalAutocheckpoint(), greaterThan(0), reason: 'nothing of the pause comes late');
      expect((await pause()).keyDbCheckpointed, isTrue);
      messenger.dispose();
      await keys.close();
      await others.close();
      expect(timers, contains(drainTimeout), reason: 'the pipe uses the requested drain timeout');
    });
  }
}

const OutboundEntry _sealed = OutboundEntry(
  groupId: 'g',
  eventId: 'e',
  type: TestEventTypes.directMessage,
  recipientAddr: 'bob',
  encodedPayload: 'sealed',
  createdAt: 1,
);

class _Store extends InMemoryProtocolStore implements WriteThroughProtocolStore {
  _Store(this._timeline, {this.isFull = false})
    : super(identityKeyPair: generateIdentityKeyPair(), localAddressId: generateRegistrationId(false));
  final List<String> _timeline;
  final bool isFull;

  @override
  Future<void> writeThrough() async => isFull ? throw StateError('disk full') : _timeline.add('written through');
}

/// Says when a batch begins to write the key store through, and whether that write still waits. SQLite lets it wait five seconds
/// for a lock somebody else holds; a pause that waited behind it would only be through after it.
class _WatchedStore extends SqliteProtocolStore {
  _WatchedStore(SignalKeyDatabase keys) : super(dao: keys.dao, localRegistrationId: 1);
  final Completer<void> _began = Completer<void>();
  bool isWriting = false;

  Future<void> get writeBegan => _began.future;

  @override
  Future<void> writeThrough() async {
    isWriting = true;
    final Future<void> write = super.writeThrough();
    if (!_began.isCompleted) _began.complete();
    try {
      await write;
    } finally {
      isWriting = false;
    }
  }
}

class _Outbound implements OutboundTransport {
  _Outbound(this._timeline);
  final List<String> _timeline;

  @override
  Future<BatchResult> sendBatch(List<OutboundEnvelope> events) async {
    _timeline.add('sent');
    return const BatchResult(serverTimestamp: 1, recipientResults: <RecipientResult>[], success: true);
  }
}
