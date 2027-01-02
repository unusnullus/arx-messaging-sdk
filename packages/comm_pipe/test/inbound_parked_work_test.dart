import 'dart:async';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

void main() {
  late String dbPath;

  setUp(() async {
    final Directory directory = await Directory.systemTemp.createTemp(
      'parked_work_',
    );
    addTearDown(() => directory.delete(recursive: true));
    dbPath = '${directory.path}/events.sqlite';
  });

  Future<EventStoreSqlite> open() => EventStoreSqlite.open(
    dbPath: dbPath,
    clock: SystemClock(),
    registry: kTestEventTypeRegistry,
  );

  Future<void> seed(
    List<String> ids, {
    Map<String, EventType> types = const <String, EventType>{},
    String? senderAddr,
  }) async {
    final EventStoreSqlite store = await open();
    try {
      await store.parkDecodedInbound(<ParkedInboundEntry>[
        for (final String id in ids)
          ParkedInboundEntry(
            eventId: id,
            eventName: (types[id] ?? TestEventTypes.directMessage).wireValue,
            senderAddr: senderAddr,
            timestamp: 1000,
            payload: <String, dynamic>{'text': id},
            awaitsDurableCommit: true,
          ),
      ]);
    } finally {
      store.close();
    }
  }

  Future<void> session(
    Future<void> Function(CommPipe, EventStoreSqlite, List<Envelope>) verify, {
    bool signal = true,
    bool Function(EventType)? select,
    void Function(QuarantinedInboundEvent)? onQuarantined,
    Future<void> Function(QuarantinedInboundEvent)? beforeQuarantine,
    InboundPipeLog? onLog,
    MockOutboundTransport? outbound,
  }) async {
    final EventStoreSqlite store = await open();
    final CommPipe pipe = CommPipe(
      config: CommPipeConfig(
        awaitInboundCommit: (EventType _) => true,
        signalParkedInboundWork: signal
            ? select ?? (EventType type) => type.channel == EventChannel.message
            : null,
        onQuarantined: onQuarantined,
        beforeQuarantine: beforeQuarantine,
        inboundOnLog: onLog,
      ),
      store: store,
      transports: TransportBundle(
        inbound: MockInboundTransport(),
        outbound: outbound ?? MockOutboundTransport(),
      ),
      registry: kTestEventTypeRegistry,
    );
    final List<Envelope> received = <Envelope>[];
    final StreamSubscription<Envelope> subscription = pipe
        .on(EventChannel.message)
        .listen(received.add);
    try {
      await pipe.start();
      await pipe.processInbound();
      await verify(pipe, store, received);
    } finally {
      await subscription.cancel();
      await pipe.shutdown();
      pipe.dispose();
      store.close();
    }
  }

  Future<List<(String, int)>> counts(EventStoreSqlite store) async =>
      <(String, int)>[
        for (final ParkedInboundEntry entry in await store.getParkedInbound())
          (entry.eventId, entry.redeliveries),
      ];

  const int lastTry = InboundPipe.kMaxParkedRedeliveries + 1;

  test(
    'parked events stay in order across starts until their work begins',
    () async {
      await seed(<String>['first', 'second']);
      final List<QuarantinedInboundEvent> reports = <QuarantinedInboundEvent>[];
      final List<List<String>> deliveries = <List<String>>[];
      for (int i = 0; i < lastTry + 3; i++) {
        await session((_, _, received) async {
          deliveries.add(received.map((Envelope e) => e.id).toList());
        }, onQuarantined: reports.add);
      }
      expect(deliveries, everyElement(<String>['first', 'second']));
      expect(reports, isEmpty);
    },
  );

  test(
    'a parked event has the same last try and report when work begins',
    () async {
      await seed(<String>['first']);
      final List<QuarantinedInboundEvent> reports = <QuarantinedInboundEvent>[];
      for (int attempt = 1; attempt <= lastTry; attempt++) {
        await session((_, store, received) async {
          expect(received.map((Envelope e) => e.id), <String>['first']);
          expect(reports, isEmpty);
          final Envelope envelope = received.single;
          await Future.wait(
            <Future<void>?>[
              envelope.beginParkedInboundWork(),
              envelope.beginParkedInboundWork(),
            ].nonNulls,
          );
          expect(await counts(store), <(String, int)>[('first', attempt)]);
          expect(reports, hasLength(attempt == lastTry ? 1 : 0));
        }, onQuarantined: reports.add);
      }
      await session((_, store, received) async {
        expect(received, isEmpty);
        expect(await counts(store), isEmpty);
      }, onQuarantined: reports.add);
      expect(
        (reports.single.eventId, reports.single.reason),
        ('first', 'downstream: never settled'),
      );
    },
  );

  test(
    'a try belongs to the event whose work began and a deferral resets that try',
    () async {
      await seed(<String>['waiting', 'deferred', 'begun']);
      await session((pipe, store, received) async {
        final Envelope deferred = received[1];
        await deferred.beginParkedInboundWork();
        expect(await counts(store), <(String, int)>[
          ('waiting', 0),
          ('deferred', 1),
          ('begun', 0),
        ]);
        expect(await pipe.retryKeptInbound(deferred.id, 'try later'), isTrue);
        await expectLater(deferred.beginParkedInboundWork(), throwsStateError);
        await received[2].beginParkedInboundWork();
      });
      await session((_, store, received) async {
        expect(received.map((Envelope e) => e.id), <String>[
          'waiting',
          'deferred',
          'begun',
        ]);
        expect(await counts(store), <(String, int)>[
          ('waiting', 0),
          ('deferred', 0),
          ('begun', 1),
        ]);
      });
    },
  );

  test(
    'a host without a begin signal keeps the existing tries and report',
    () async {
      await seed(<String>['first', 'second']);
      final List<QuarantinedInboundEvent> reports = <QuarantinedInboundEvent>[];
      for (int attempt = 1; attempt <= lastTry; attempt++) {
        await session(
          (_, store, received) async {
            expect(received.map((Envelope e) => e.id), <String>[
              'first',
              'second',
            ]);
            expect(received.first.beginParkedInboundWork(), isNull);
            expect(await counts(store), <(String, int)>[
              ('first', attempt),
              ('second', 0),
            ]);
            expect(reports, hasLength(attempt == lastTry ? 1 : 0));
          },
          signal: false,
          onQuarantined: reports.add,
        );
      }
      await session(
        (_, store, received) async {
          expect(received.map((Envelope e) => e.id), <String>['second']);
          expect(await counts(store), <(String, int)>[('second', 1)]);
        },
        signal: false,
        onQuarantined: reports.add,
      );
      expect(
        (reports.single.eventId, reports.single.reason),
        ('first', 'downstream: never settled'),
      );
    },
  );

  test(
    'an unresolved signalled try keeps its place in a mixed queue',
    () async {
      await seed(
        <String>['first', 'second'],
        types: <String, EventType>{'second': TestEventTypes.locationMessage},
      );
      final List<QuarantinedInboundEvent> reports = <QuarantinedInboundEvent>[];
      bool select(EventType type) => type == TestEventTypes.directMessage;

      for (int attempt = 1; attempt <= lastTry; attempt++) {
        await session(
          (_, store, received) async {
            expect(received.map((Envelope e) => e.id), <String>[
              'first',
              'second',
            ]);
            await received.first.beginParkedInboundWork();
            expect(await counts(store), <(String, int)>[
              ('first', attempt),
              ('second', 0),
            ]);
          },
          select: select,
          onQuarantined: reports.add,
        );
      }
      await session(
        (_, store, received) async {
          expect(received.map((Envelope e) => e.id), <String>['second']);
          expect(await counts(store), <(String, int)>[('second', 1)]);
        },
        select: select,
        onQuarantined: reports.add,
      );
      expect(reports.single.eventId, 'first');
    },
  );

  test('an ordinary try rechecks the parked row before work', () async {
    await seed(<String>['first']);
    await session((_, store, received) async {
      final sqlite.Database other = sqlite.sqlite3.open(dbPath);
      try {
        other.execute('DELETE FROM cp_inbound_parked');
        await expectLater(
          received.single.beginParkedInboundWork(),
          throwsStateError,
        );
        expect(await counts(store), isEmpty);
      } finally {
        other.dispose();
      }
    });
  });

  for (final bool removed in <bool>[true, false]) {
    test(
      removed
          ? 'the last try rechecks a removed parked row'
          : 'the last try can be handed over again after a lookup failure',
      () async {
        await seed(<String>['first'], senderAddr: 'peer');
        final sqlite.Database other = sqlite.sqlite3.open(dbPath);
        addTearDown(other.dispose);
        other.execute(
          'UPDATE cp_inbound_parked SET redeliveries = ?',
          <Object?>[lastTry - 1],
        );
        final MockOutboundTransport outbound = MockOutboundTransport();
        await session(
          (pipe, store, received) async {
            final Envelope first = received.single;
            await expectLater(
              first.beginParkedInboundWork(),
              throwsA(anything),
            );
            await pipe.flush();
            expect(outbound.sentBatches, isEmpty);
            expect(
              other
                  .select('SELECT redeliveries FROM cp_inbound_parked')
                  .map((sqlite.Row row) => row['redeliveries']),
              removed ? isEmpty : <int>[lastTry - 1],
            );
            if (!removed) {
              other.execute(
                'UPDATE cp_inbound_parked SET parked_at = ?',
                <Object?>[DateTime.now().millisecondsSinceEpoch],
              );
              await pipe.processInbound();
              expect(received.map((Envelope e) => e.id), <String>[
                'first',
                'first',
              ]);
              await expectLater(
                first.beginParkedInboundWork(),
                throwsStateError,
              );
              await received.last.beginParkedInboundWork();
              expect(await counts(store), <(String, int)>[('first', lastTry)]);
            }
          },
          outbound: outbound,
          beforeQuarantine: (_) async {
            other.execute(
              removed
                  ? 'DELETE FROM cp_inbound_parked'
                  : "UPDATE cp_inbound_parked SET parked_at = 'unreadable'",
            );
          },
        );
      },
    );
  }

  test('a selector failure uses the default and the queue continues', () async {
    await seed(
      <String>['first', 'second'],
      types: <String, EventType>{'second': TestEventTypes.locationMessage},
    );
    final List<String> warnings = <String>[];
    await session(
      (pipe, store, received) async {
        await pipe.processInbound();
        expect(received.map((Envelope e) => e.id), <String>['first', 'second']);
        expect(received.first.beginParkedInboundWork(), isNull);
        await received.last.beginParkedInboundWork();
        expect(await counts(store), <(String, int)>[
          ('first', 1),
          ('second', 1),
        ]);
      },
      select: (EventType type) {
        if (type == TestEventTypes.directMessage)
          throw StateError('selector test detail');
        return true;
      },
      onLog: (LogLevel level, String message) {
        if (level == LogLevel.warn) warnings.add(message);
      },
    );
    expect(
      warnings.single,
      allOf(contains('selector'), isNot(contains('selector test detail'))),
    );
  });

  for (final bool isLast in <bool>[false, true]) {
    test(
      'a failed try write ${isLast ? 'stops the last try' : 'allows work before the last try'}',
      () async {
        await seed(<String>['first']);
        final int initial = isLast ? lastTry - 1 : 0;
        final sqlite.Database db = sqlite.sqlite3.open(dbPath);
        addTearDown(db.dispose);
        db.execute('UPDATE cp_inbound_parked SET redeliveries = ?', <Object?>[
          initial,
        ]);
        final List<String> warnings = <String>[];
        await session(
          (pipe, store, received) async {
            db.execute('''
          CREATE TRIGGER reject_try BEFORE UPDATE OF redeliveries ON cp_inbound_parked
          BEGIN SELECT RAISE(ABORT, 'try write failed'); END
        ''');
            final Envelope envelope = received.single;
            if (isLast) {
              await expectLater(
                envelope.beginParkedInboundWork(),
                throwsA(isA<sqlite.SqliteException>()),
              );
              expect(await counts(store), <(String, int)>[('first', initial)]);
              db.execute('DROP TRIGGER reject_try');
              await envelope.beginParkedInboundWork();
              expect(await counts(store), <(String, int)>[('first', lastTry)]);
            } else {
              await envelope.beginParkedInboundWork();
              await envelope.beginParkedInboundWork();
              expect(await counts(store), <(String, int)>[('first', 0)]);
              expect(warnings.single, contains('SqliteException'));
              await pipe.confirmInboundCommitted(envelope.id);
              expect(await counts(store), isEmpty);
            }
          },
          onLog: (LogLevel level, String message) {
            if (level == LogLevel.warn) warnings.add(message);
          },
        );
      },
    );
  }
}
