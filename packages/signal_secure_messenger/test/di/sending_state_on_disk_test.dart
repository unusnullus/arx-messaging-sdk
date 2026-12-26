import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:get_it/get_it.dart';
// ignore: depend_on_referenced_packages
import 'package:signal_crypto/signal_crypto.dart' show SignalKeyDatabase, SqliteProtocolStore;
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

  for (final bool isInCall in <bool>[false, true]) {
    test('a pause does not wait behind a key store somebody else holds${isInCall ? ', in a call neither' : ''}', () async {
      final SignalKeyDatabase keys = await SignalKeyDatabase.open('${dir.path}/signal_keys.db');
      final SecureMessenger messenger = await SecureMessengerFactory.create(
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: _Outbound(timeline),
        eventStore: events,
        protocolStore: SqliteProtocolStore(dao: keys.dao, localRegistrationId: 1),
        fetchPreKeys: (String _) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload _) async {},
      );
      await events.enqueue(_sealed);
      final sqlite.Database holder = sqlite.sqlite3.open('${dir.path}/signal_keys.db')..execute('BEGIN IMMEDIATE');

      final Future<void> flush = messenger.flush();
      await Future<void>.delayed(const Duration(milliseconds: 50));
      final Stopwatch watch = Stopwatch()..start();
      Future<SecureMessengerSuspendOutcome> pause() =>
          messenger.quiesceForSuspend(stopTransports: !isInCall, drainTimeout: const Duration(milliseconds: 200));
      final SecureMessengerSuspendOutcome held = await pause();
      expect(watch.elapsedMilliseconds, lessThan(1500), reason: 'SQLite itself waits five seconds for the lock');
      expect((held.pipe.isKeyStoreQuiet, held.keyDbCheckpointed), (false, false));

      holder
        ..execute('ROLLBACK')
        ..dispose();
      await flush;
      expect(timeline, <String>['sent']);
      final SecureMessengerSuspendOutcome free = await pause();
      expect((free.pipe.isKeyStoreQuiet, free.keyDbCheckpointed), (true, true));
      messenger.dispose();
      await keys.close();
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
  _Store(this._timeline) : super(identityKeyPair: generateIdentityKeyPair(), localAddressId: generateRegistrationId(false));
  final List<String> _timeline;

  @override
  Future<void> writeThrough() async => _timeline.add('written through');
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
