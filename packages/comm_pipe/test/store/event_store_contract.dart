// PRD-279D D.2 step 4a (AM-2558) — the behaviour contract every EventStore
// backend must pass: EventStoreSqlite today, a browser store (SQLite-WASM/OPFS
// or IndexedDB, PRD-279 §22 decision 3) next. A backend binds it with
// [defineEventStoreContract]; see event_store_sqlite_contract_test.dart.
//
// It pins OBSERVABLE semantics — what the interface doc promises and what
// OutboundPipe / InboundPipe / DedupTracker rely on — never a SQLite incidental
// (rowid order, WAL, PRAGMA, SQL). Imports only the browser-safe barrel and
// package:test, so it can run against a browser store under `-p chrome`.
//
// AM-2559 decided the items the first version left open (each is now stated
// in the interface doc and pinned below): cooldown runs from the last attempt
// a failed send stamps, tiers 1–2 skip it, order is wire-type tier not
// Priority, every non-sent status stores PENDING, a duplicate outbound id is
// ignored, hasPendingOutbound counts PENDING rows only, storeInbound keeps the
// status and the retry fields, updateLastInboundSeqno is last-seen, the seqno
// tie-break is global, deleteDispatched takes every acked row, and the poison
// cap and the source-state guards are documented.
//
// ── Default-bodied members: required or optional ──────────────────────────
// Ten members have a default body. The defaults that would silently break a
// caller are REQUIRED; the rest are optimisations the defaults already satisfy:
//
//   findReplaceableByKey            REQUIRED — replace-by-key sends; the []
//                                   default appends every retry and edit.
//   findPendingEventIdsByMetadata   REQUIRED — cancel-by-message; the []
//                                   default still sends a message the user
//                                   deleted.
//   getInboundById                  REQUIRED — AM-1925 failure routing; the
//                                   null default drops the placeholder.
//   close                           REQUIRED for a store holding a handle —
//                                   the stack is re-initialised in-process.
//                                   No case can observe a leaked handle, so
//                                   a backend proves this in its harness:
//                                   dispose deletes the storage, which
//                                   IndexedDB, for one, blocks while a
//                                   connection is still open.
//   hasPendingOutbound              optional — only its safety clause is
//                                   pinned (true while a pending row exists).
//   storeInboundRecordingProcessed  optional — pinned by outcome only.
//   markProcessingMany              optional — pinned by outcome only.
//   markDispatchedMany              optional — pinned by outcome only.
//   checkpoint                      optional — pinned as data-neutral.
//   configureAutoReclaim            optional — pinned as data-neutral.
//
// ── Deliberately unspecified ──────────────────────────────────────────────
// A backend may do either here:
//   * markProcessing on a row whose nextAttemptAt is still in the future.
//   * markDispatched on an acked row (SQLite leaves it acked).
//   * whether re-recording a dedup id restamps it (SQLite keeps the first
//     stamp; an upsert only lengthens the dedup window).
//   * getPendingInbound with limit <= 0; a second live instance on the same
//     storage (crash durability without close — backend-specific).
import 'package:comm_pipe/comm_pipe_core.dart';
import 'package:test/test.dart';

/// What a backend supplies to run the contract. One harness per test.
abstract class EventStoreContractHarness {
  /// Opens a store on FRESH, empty backing storage. It must read time from
  /// [clock] and resolve event types through [contractEventTypeRegistry].
  Future<EventStore> open(Clock clock);

  /// Closes [store] and opens a new instance on the SAME backing storage — a
  /// process restart or a page reload.
  Future<EventStore> reopen(EventStore store, Clock clock);

  /// Closes the last store this harness opened and deletes its storage. Fail
  /// here when the storage cannot be deleted — IndexedDB's `deleteDatabase`
  /// reports `blocked` while a connection is open — because that is how a
  /// store whose [EventStore.close] leaks its handle shows up.
  Future<void> dispose();
}

/// A time far beyond any clock the contract sets, as ms since epoch. A
/// literal, not `farFutureMs`: dart2js truncates shifts to 32 bits (that is 0).
const int farFutureMs = 4102444800000; // 2100-01-01T00:00:00Z

/// A controllable [Clock] in whole milliseconds, so cutoffs are exact.
final class ContractClock implements Clock {
  ContractClock([int startMs = 1000000]) : _nowMs = startMs;

  int _nowMs;

  int get nowMs => _nowMs;

  set nowMs(int value) => _nowMs = value;

  void advance(Duration by) => _nowMs += by.inMilliseconds;

  @override
  Future<DateTime> now() async => DateTime.fromMillisecondsSinceEpoch(_nowMs, isUtc: true);
}

/// Event types the contract enqueues. The call and reaction wire values are
/// the ones EventStoreSqlite's dequeue tiers are keyed on, so the cases
/// exercise that path too.
abstract final class ContractEventTypes {
  static const EventType message = EventType('contract_message', EventChannel.message);
  static const EventType other = EventType('contract_other', EventChannel.message);
  static const EventType incomingCall = EventType('incoming_call', EventChannel.call);
  static const EventType acceptedCall = EventType('accepted_call', EventChannel.call);
  static const EventType renegotiateCall = EventType('renegotiate_call', EventChannel.call);
  static const EventType callCandidate = EventType('call_candidate_add', EventChannel.call);
  static const EventType endCall = EventType('end_call', EventChannel.call);
  static const EventType rejectCall = EventType('reject_call', EventChannel.call);
  static const EventType callE2eEnd = EventType('call_e2e_end', EventChannel.call);
  static const EventType callE2eReject = EventType('call_e2e_reject', EventChannel.call);
  static const EventType reaction = EventType('message_reaction', EventChannel.message);

  static const List<EventType> values = <EventType>[
    message,
    other,
    incomingCall,
    acceptedCall,
    renegotiateCall,
    callCandidate,
    endCall,
    rejectCall,
    callE2eEnd,
    callE2eReject,
    reaction,
  ];
}

/// The registry a harness opens its store with.
final EventTypeRegistry contractEventTypeRegistry = EventTypeRegistry(ContractEventTypes.values);

/// Defines the contract as a `group` named [label]. [maxRequeues] is the
/// backend's inbound poison cap: a row is requeued that many times, and the
/// next in-flight requeue quarantines it (5 for EventStoreSqlite).
void defineEventStoreContract({required String label, required EventStoreContractHarness Function() createHarness, int maxRequeues = 5}) {
  group('EventStore contract — $label', () {
    late EventStoreContractHarness harness;
    late ContractClock clock;
    late EventStore store;

    setUp(() async {
      harness = createHarness();
      clock = ContractClock();
      store = await harness.open(clock);
    });

    tearDown(() => harness.dispose());

    Future<void> reopen() async {
      store = await harness.reopen(store, clock);
    }

    OutboundEntry out(
      String eventId, {
      EventType type = ContractEventTypes.message,
      String to = 'peer-1',
      int createdAt = 1,
      String groupId = '',
      String payload = 'payload',
      Priority priority = Priority.normal,
      int sendAttempts = 0,
      int? sentAt,
      Map<String, dynamic> metadata = const <String, dynamic>{},
      int? seqno,
      String? replaceKey,
    }) => OutboundEntry(
      groupId: groupId,
      eventId: eventId,
      type: type,
      recipientAddr: to,
      encodedPayload: payload,
      createdAt: createdAt,
      priority: priority,
      sendAttempts: sendAttempts,
      sentAt: sentAt,
      metadata: metadata,
      seqno: seqno,
      replaceKey: replaceKey,
    );

    InboundEntry inb(
      String eventId, {
      int timestamp = 1,
      String from = 'sender-1',
      String eventName = 'contract_message',
      String rawData = '{"x":1}',
      int? seqno,
      bool isBusy = false,
      String? encryptionType,
      String? cleartextChatId,
    }) => InboundEntry(
      eventId: eventId,
      eventName: eventName,
      rawData: rawData,
      senderAddr: from,
      timestamp: timestamp,
      seqno: seqno,
      isBusy: isBusy,
      encryptionType: encryptionType,
      cleartextChatId: cleartextChatId,
    );

    Future<List<String>> readyIds({int limit = 100, Duration cooldown = Duration.zero, int? maxAttempts}) async => <String>[
      for (final OutboundEntry e in await store.dequeueReady(limit: limit, cooldown: cooldown, maxAttempts: maxAttempts)) e.eventId,
    ];

    Future<List<String>> pendingIds({int limit = 100, int? nowMs}) async => <String>[
      for (final InboundEntry e in await store.getPendingInbound(limit: limit, nowMs: nowMs)) e.eventId,
    ];

    Future<InboundEntryStatus?> statusOf(String eventId) async => (await store.getInboundById(eventId))?.status;

    /// Stores [eventId] and walks it to [status] through the real transitions,
    /// so the guards on each step are exercised, not bypassed.
    Future<void> seedInbound(String eventId, InboundEntryStatus status, {int timestamp = 1}) async {
      await store.storeInbound(inb(eventId, timestamp: timestamp));
      if (status != InboundEntryStatus.pending) {
        expect(await store.markProcessing(eventId), isTrue);
      }
      // Exactly one guarded transition out of `processing` per target state.
      final Future<void> Function()? step = switch (status) {
        InboundEntryStatus.pending || InboundEntryStatus.processing => null,
        InboundEntryStatus.processed => () => store.markDispatched(eventId),
        InboundEntryStatus.acked => () => store.markAcked(eventId),
        InboundEntryStatus.failed => () => store.markQuarantined(eventId, lastError: 'seeded'),
      };
      await step?.call();
      expect(await statusOf(eventId), status, reason: 'seeding $eventId');
    }

    void expectInboundFields(InboundEntry actual, InboundEntry expected) {
      expect(actual.eventId, expected.eventId);
      expect(actual.eventName, expected.eventName);
      expect(actual.rawData, expected.rawData);
      expect(actual.senderAddr, expected.senderAddr);
      expect(actual.timestamp, expected.timestamp);
      expect(actual.seqno, expected.seqno);
      expect(actual.isBusy, expected.isBusy);
      expect(actual.encryptionType, expected.encryptionType);
      expect(actual.cleartextChatId, expected.cleartextChatId);
    }

    // ── Outbound ────────────────────────────────────────────────────────

    group('outbound queue', () {
      test('an enqueued entry comes back from dequeueReady with every field', () async {
        final OutboundEntry entry = out(
          'o-1',
          groupId: 'g-1',
          to: 'peer-ä',
          payload: 'héllo 🌍 \u0000 end',
          createdAt: 42,
          priority: Priority.high,
          sendAttempts: 2,
          metadata: <String, dynamic>{
            'messageId': 'm-1',
            'int': 5,
            'double': 2.5,
            'bool': true,
            'null': null,
            'nested': <String, dynamic>{
              'list': <dynamic>[1, 'two', null],
            },
          },
          seqno: 7,
          replaceKey: 'k-1',
        );
        await store.enqueue(entry);

        final OutboundEntry got = (await store.dequeueReady(cooldown: Duration.zero)).single;
        expect(got.eventId, 'o-1');
        expect(got.groupId, 'g-1');
        expect(got.type, ContractEventTypes.message);
        expect(got.type.channel, EventChannel.message, reason: 'resolved through the registry');
        expect(got.recipientAddr, 'peer-ä');
        expect(got.encodedPayload, 'héllo 🌍 \u0000 end');
        expect(got.createdAt, 42);
        expect(got.priority, Priority.high);
        expect(got.sendAttempts, 2);
        expect(got.sentAt, isNull);
        expect(got.metadata, entry.metadata);
        expect(got.metadata['int'], isA<int>());
        expect(got.metadata['double'], isA<double>());
        expect(got.seqno, 7);
        expect(got.replaceKey, 'k-1');
        expect(got.status, EventStatus.queued);
      });

      test('null seqno, null replaceKey, empty groupId and empty metadata round-trip as such', () async {
        await store.enqueue(out('o-plain'));
        final OutboundEntry got = (await store.dequeueReady()).single;
        expect(got.seqno, isNull);
        expect(got.replaceKey, isNull);
        expect(got.groupId, '');
        expect(got.metadata, isEmpty);
      });

      test('an empty store has nothing ready, and dequeueReady claims nothing', () async {
        expect(await store.dequeueReady(), isEmpty);
        await store.enqueue(out('o-1', createdAt: 1));
        await store.enqueue(out('o-2', createdAt: 2));
        expect(await readyIds(), <String>['o-1', 'o-2']);
        expect(await readyIds(), <String>['o-1', 'o-2'], reason: 'a second call returns the same rows');
        expect((await store.dequeueReady()).first.sendAttempts, 0);
        expect(await store.hasOutboundEvent('o-1'), isTrue);
      });

      test('a row marked sent is never ready again, whatever its type, cooldown or the clock', () async {
        await store.enqueue(out('msg'));
        await store.enqueue(out('call', type: ContractEventTypes.incomingCall, priority: Priority.high));
        await store.enqueue(out('react', type: ContractEventTypes.reaction));
        for (final String id in <String>['msg', 'call', 'react']) {
          await store.updateOutboundStatus(id, EventStatus.sent, sentAt: clock.nowMs, sendAttempts: 1);
        }
        clock.advance(const Duration(days: 30));
        expect(await store.dequeueReady(cooldown: Duration.zero), isEmpty);
        for (final String id in <String>['msg', 'call', 'react']) {
          expect(await store.hasOutboundEvent(id), isTrue, reason: '$id is still stored, waiting for the peer ACK');
        }
      });

      test('limit caps the batch; a larger limit returns every eligible row', () async {
        for (int i = 0; i < 5; i++) {
          await store.enqueue(out('o-$i', createdAt: i));
        }
        expect(await readyIds(limit: 2), <String>['o-0', 'o-1']);
        expect(await readyIds(limit: 50), hasLength(5));
      });

      // Call rows are Priority.high, as the pipe enqueues them, so the order
      // below holds whether a store orders by Priority (the interface doc) or
      // by wire-type tier (EventStoreSqlite). Among the normal rows the
      // reaction is also the oldest, for the same reason.
      test('high-priority call signaling first, then the rest; oldest first within each', () async {
        await store.enqueue(out('m-late', createdAt: 3));
        await store.enqueue(out('end', type: ContractEventTypes.endCall, createdAt: 1));
        await store.enqueue(out('react', type: ContractEventTypes.reaction, createdAt: 0));
        await store.enqueue(out('accept', type: ContractEventTypes.acceptedCall, priority: Priority.high, createdAt: 2));
        await store.enqueue(out('m-early', createdAt: 2));
        await store.enqueue(out('offer', type: ContractEventTypes.incomingCall, priority: Priority.high, createdAt: 3));
        await store.enqueue(out('cand', type: ContractEventTypes.callCandidate, priority: Priority.high, createdAt: 4));
        await store.enqueue(out('reneg', type: ContractEventTypes.renegotiateCall, priority: Priority.high, createdAt: 5));
        expect(await readyIds(), <String>['accept', 'offer', 'cand', 'reneg', 'react', 'end', 'm-early', 'm-late']);
      });

      test('call signaling fills a short batch before anything else, and never past the limit', () async {
        await store.enqueue(out('m', createdAt: 1));
        await store.enqueue(out('react', type: ContractEventTypes.reaction, createdAt: 0));
        await store.enqueue(out('offer', type: ContractEventTypes.incomingCall, priority: Priority.high, createdAt: 9));
        await store.enqueue(out('accept', type: ContractEventTypes.acceptedCall, priority: Priority.high, createdAt: 10));
        expect(await readyIds(limit: 1), <String>['offer']);
        expect(await readyIds(limit: 3), <String>['offer', 'accept', 'react']);
      });

      test('cooldown holds back an attempted row sent at sentAt until the cooldown has elapsed', () async {
        await store.enqueue(out('held', sentAt: clock.nowMs, sendAttempts: 1));
        await store.enqueue(out('fresh', createdAt: 2));
        const Duration cooldown = Duration(seconds: 60);
        expect(await readyIds(cooldown: cooldown), <String>['fresh']);
        clock.advance(const Duration(seconds: 59));
        expect(await readyIds(cooldown: cooldown), <String>['fresh']);
        clock.advance(const Duration(seconds: 2));
        expect(await readyIds(cooldown: cooldown), unorderedEquals(<String>['held', 'fresh']));
      });

      test('a failed attempt starts the cooldown: incrementSendAttempts stamps lastAttemptAt (AM-2559)', () async {
        // The product bug: the pipe stamps sentAt only on success, so a failed
        // send had no stamp, was ready again on the next 500 ms tick, and burned
        // its whole attempt budget in seconds instead of over the cooldown.
        await store.enqueue(out('m'));
        expect(await readyIds(cooldown: const Duration(seconds: 60)), <String>['m'], reason: 'never attempted: ready at once');
        final int attemptedAt = clock.nowMs;
        expect(await store.incrementSendAttempts('m'), 1);
        const Duration cooldown = Duration(seconds: 60);
        expect(await readyIds(cooldown: cooldown), isEmpty, reason: 'just failed: held');
        clock.advance(const Duration(seconds: 59));
        expect(await readyIds(cooldown: cooldown), isEmpty);
        clock.advance(const Duration(seconds: 1));
        final List<OutboundEntry> ready = await store.dequeueReady(cooldown: cooldown);
        expect(ready.map((OutboundEntry e) => e.eventId), <String>['m'], reason: 'the boundary is inclusive');
        expect(ready.single.lastAttemptAt, attemptedAt);
        expect(ready.single.sentAt, isNull, reason: 'a failed attempt is not a submission');
        expect(await readyIds(), <String>['m'], reason: 'a zero cooldown never holds anything');
      });

      test('call signaling and reactions skip the cooldown; everything else waits (AM-2559)', () async {
        await store.enqueue(out('call', type: ContractEventTypes.incomingCall, priority: Priority.high, createdAt: 1));
        await store.enqueue(out('react', type: ContractEventTypes.reaction, createdAt: 2));
        await store.enqueue(out('msg', createdAt: 3));
        for (final String id in <String>['call', 'react', 'msg']) {
          await store.incrementSendAttempts(id);
        }
        expect(await readyIds(cooldown: const Duration(seconds: 60)), <String>['call', 'react']);
        clock.advance(const Duration(seconds: 60));
        expect(await readyIds(cooldown: const Duration(seconds: 60)), <String>['call', 'react', 'msg']);
      });

      test('a hang-up or a decline has two attempts more, 5 seconds after each of its first two (AM-5418)', () async {
        const Duration cooldown = Duration(seconds: 60);
        const List<EventType> callEnds = <EventType>[
          ContractEventTypes.endCall,
          ContractEventTypes.rejectCall,
          ContractEventTypes.callE2eEnd,
          ContractEventTypes.callE2eReject,
        ];
        await store.enqueue(out('msg', createdAt: 1));
        for (final (int i, EventType type) in callEnds.indexed) {
          await store.enqueue(out(type.wireValue, type: type, createdAt: 2 + i));
        }
        final List<String> ends = <String>[for (final EventType type in callEnds) type.wireValue];
        Future<List<String>> ready() => readyIds(cooldown: cooldown, maxAttempts: 5);
        expect(await ready(), <String>['msg', ...ends], reason: 'never attempted: by age');

        await store.incrementSendAttempts('msg');
        for (final int seconds in <int>[5, 5, 60, 60, 60, 60]) {
          for (final String id in ends) {
            await store.incrementSendAttempts(id);
          }
          clock.advance(Duration(seconds: seconds) - const Duration(milliseconds: 1));
          expect(await ready(), isNot(contains(anyOf(ends))), reason: 'held for $seconds s');
          clock.advance(const Duration(milliseconds: 1));
          expect(await ready(), <String>[if (seconds == 60) 'msg', ...ends], reason: 'ready after $seconds s');
        }
        for (final String id in ends) {
          await store.incrementSendAttempts(id);
        }
        for (int i = 2; i <= 5; i++) {
          await store.incrementSendAttempts('msg');
        }
        clock.advance(const Duration(hours: 1));
        expect(await ready(), isEmpty, reason: 'seven attempts for a hang-up, five for a message');
      });

      test('a cooldown under 5 seconds holds a hang-up no longer than it says (AM-5418)', () async {
        await store.enqueue(out('end', type: ContractEventTypes.endCall));
        await store.incrementSendAttempts('end');
        expect(await readyIds(), <String>['end'], reason: 'a zero cooldown never holds anything');
        const Duration cooldown = Duration(seconds: 2);
        expect(await readyIds(cooldown: cooldown), isEmpty);
        clock.advance(cooldown);
        expect(await readyIds(cooldown: cooldown), <String>['end']);
      });

      test('dequeue order is wire-type tier, then age; Priority is stored but not an ordering input (AM-2559)', () async {
        await store.enqueue(out('msg-high', priority: Priority.high, createdAt: 1));
        await store.enqueue(out('react-low', type: ContractEventTypes.reaction, priority: Priority.low, createdAt: 2));
        await store.enqueue(out('call-low', type: ContractEventTypes.callCandidate, priority: Priority.low, createdAt: 3));
        await store.enqueue(out('msg-low-older', priority: Priority.low, createdAt: 0));
        final List<OutboundEntry> ready = await store.dequeueReady();
        expect(ready.map((OutboundEntry e) => e.eventId), <String>['call-low', 'react-low', 'msg-low-older', 'msg-high']);
        expect(ready.first.priority, Priority.low, reason: 'priority round-trips');
        expect(ready.last.priority, Priority.high);
      });

      test('updateOutboundStatus persists two states: sent-like is submitted, anything else is pending and ready (AM-2559)', () async {
        await store.enqueue(out('x'));
        for (final EventStatus status in <EventStatus>[
          EventStatus.encoding,
          EventStatus.sending,
          EventStatus.failed,
          EventStatus.cancelled,
          EventStatus.queued,
        ]) {
          await store.updateOutboundStatus('x', status);
          final OutboundEntry row = (await store.dequeueReady()).single;
          expect(row.status, EventStatus.queued, reason: '$status stores PENDING');
          expect(await store.hasPendingOutbound(), isTrue, reason: '$status');
        }
        for (final EventStatus status in <EventStatus>[EventStatus.delivered, EventStatus.deliveredNoAck, EventStatus.sent]) {
          await store.updateOutboundStatus('x', status);
          expect(await store.dequeueReady(), isEmpty, reason: '$status stores SUBMITTED');
          expect(await store.hasOutboundEvent('x'), isTrue);
          await store.updateOutboundStatus('x', EventStatus.queued);
        }
      });

      test('excluding leaves rows out of every tier without using the limit, and out of the pending probe (AM-5073)', () async {
        await store.enqueue(out('held-call', type: ContractEventTypes.callCandidate, createdAt: 1));
        await store.enqueue(out('held-react', type: ContractEventTypes.reaction, createdAt: 2));
        await store.enqueue(out('held-msg', createdAt: 3));
        await store.enqueue(out('free', createdAt: 4));
        const Set<String> held = <String>{'held-call', 'held-react', 'held-msg'};
        expect((await store.dequeueReady(limit: 1, excluding: held)).map((OutboundEntry e) => e.eventId), <String>['free']);
        expect(await store.hasPendingOutbound(excluding: held), isTrue);
        expect(await store.hasPendingOutbound(excluding: <String>{...held, 'free'}), isFalse);
        expect(await store.dequeueReady(), hasLength(4), reason: 'excluding changes nothing stored');
      });

      test('a second enqueue with an existing eventId is ignored: first write wins (AM-2559)', () async {
        await store.enqueue(out('dup', payload: 'first', createdAt: 5));
        await store.enqueue(out('dup', payload: 'second', createdAt: 1, to: 'peer-2'));
        final List<OutboundEntry> ready = await store.dequeueReady();
        expect(ready, hasLength(1));
        expect(ready.single.encodedPayload, 'first');
        expect(ready.single.recipientAddr, 'peer-1');
        expect(await store.incrementSendAttempts('dup'), 1, reason: 'one row, one counter');
        await store.removeCompleted(<String>['dup']);
        expect(await store.hasOutboundEvent('dup'), isFalse, reason: 'and no second row behind it');
      });

      test('hasPendingOutbound is false once only submitted rows remain (AM-2559)', () async {
        await store.enqueue(out('a'));
        await store.enqueue(out('b', createdAt: 2));
        await store.updateOutboundStatus('a', EventStatus.sent, sentAt: 1, sendAttempts: 1);
        expect(await store.hasPendingOutbound(), isTrue, reason: 'b is still pending');
        await store.updateOutboundStatus('b', EventStatus.sent, sentAt: 1, sendAttempts: 1);
        expect(await store.hasPendingOutbound(), isFalse, reason: 'nothing left for the batch timer to flush');
        expect(await store.hasOutboundEvent('a'), isTrue, reason: 'the submitted rows are still stored');
        expect(await store.hasPendingOutbound(), isFalse);
        await store.enqueue(out('c', createdAt: 3));
        expect(await store.hasPendingOutbound(), isTrue);
      });

      test('maxAttempts excludes rows at or over the cap, call signaling included; null excludes nothing', () async {
        await store.enqueue(out('m-under', sendAttempts: 2, createdAt: 1));
        await store.enqueue(out('m-at', sendAttempts: 3, createdAt: 2));
        await store.enqueue(out('call-at', type: ContractEventTypes.incomingCall, priority: Priority.high, sendAttempts: 3));
        await store.enqueue(out('call-over', type: ContractEventTypes.acceptedCall, priority: Priority.high, sendAttempts: 4));
        await store.enqueue(out('react-at', type: ContractEventTypes.reaction, sendAttempts: 3));
        expect(await readyIds(maxAttempts: 3), <String>['m-under']);
        expect(await readyIds(), hasLength(5));
        expect(await readyIds(maxAttempts: 0), isEmpty);
      });

      test('updateOutboundStatus overwrites sendAttempts and sentAt only when given', () async {
        await store.enqueue(out('o', sendAttempts: 1));
        await store.updateOutboundStatus('o', EventStatus.queued, sendAttempts: 4);
        expect((await store.dequeueReady(cooldown: Duration.zero)).single.sendAttempts, 4);
        expect(await store.incrementSendAttempts('o'), 5);
        await store.updateOutboundStatus('o', EventStatus.queued, sendAttempts: 0);
        expect((await store.dequeueReady(cooldown: Duration.zero)).single.sendAttempts, 0, reason: 'sendAttempts: 0 resets');
        await store.updateOutboundStatus('o', EventStatus.queued, sentAt: 123);
        final OutboundEntry got = (await store.dequeueReady(cooldown: Duration.zero)).single;
        expect(got.sentAt, 123);
        expect(got.sendAttempts, 0, reason: 'omitted sendAttempts is unchanged');
      });

      test('updateOutboundStatus on an unknown id completes and creates nothing', () async {
        await store.updateOutboundStatus('ghost', EventStatus.sent, sentAt: 1, sendAttempts: 1);
        expect(await store.hasOutboundEvent('ghost'), isFalse);
      });

      test('incrementSendAttempts returns previous + 1 from the enqueued count, and 0 for an unknown id', () async {
        await store.enqueue(out('fresh'));
        await store.enqueue(out('seasoned', sendAttempts: 5));
        expect(<int>[await store.incrementSendAttempts('fresh'), await store.incrementSendAttempts('fresh')], <int>[1, 2]);
        expect(await store.incrementSendAttempts('seasoned'), 6);
        expect(await store.incrementSendAttempts('ghost'), 0);
        expect(await store.hasOutboundEvent('ghost'), isFalse);
      });

      test('incrementSendAttempts is atomic under concurrency', () async {
        await store.enqueue(out('o'));
        final List<int> values = await Future.wait(<Future<int>>[for (int i = 0; i < 20; i++) store.incrementSendAttempts('o')]);
        expect(values.toSet(), <int>{for (int i = 1; i <= 20; i++) i});
        expect((await store.dequeueReady(cooldown: Duration.zero)).single.sendAttempts, 20);
      });

      test('incrementSendAttempts changes neither status nor sentAt, and the cap then hides the row', () async {
        await store.enqueue(out('o'));
        await store.incrementSendAttempts('o');
        final OutboundEntry got = (await store.dequeueReady(cooldown: Duration.zero)).single;
        expect(got.status, EventStatus.queued);
        expect(got.sentAt, isNull);
        await store.incrementSendAttempts('o');
        await store.incrementSendAttempts('o');
        expect(await readyIds(maxAttempts: 3), isEmpty);
        expect(await store.hasOutboundEvent('o'), isTrue, reason: 'hidden, not deleted');
      });

      test('removeCompleted deletes listed rows in any state and nothing else', () async {
        await store.enqueue(out('pending'));
        await store.enqueue(out('sent'));
        await store.enqueue(out('capped', sendAttempts: 9));
        await store.enqueue(out('keep'));
        await store.updateOutboundStatus('sent', EventStatus.sent, sentAt: 1, sendAttempts: 1);
        await store.removeCompleted(<String>['pending', 'sent', 'capped', 'pending', 'unknown']);
        for (final String gone in <String>['pending', 'sent', 'capped']) {
          expect(await store.hasOutboundEvent(gone), isFalse, reason: gone);
          expect(await store.incrementSendAttempts(gone), 0, reason: gone);
        }
        expect(await readyIds(), <String>['keep']);
        await store.removeCompleted(<String>[]);
        await store.removeCompleted(<String>['pending']);
        expect(await readyIds(), <String>['keep']);
      });

      test('hasOutboundEvent is an exact, case-sensitive existence check', () async {
        await store.enqueue(out('Abc'));
        expect(await store.hasOutboundEvent('Abc'), isTrue);
        expect(await store.hasOutboundEvent('abc'), isFalse);
        expect(await store.hasOutboundEvent('Ab'), isFalse);
        expect(await store.hasOutboundEvent('never'), isFalse);
      });

      test('hasPendingOutbound is true while a pending row exists — fresh, or held back by cooldown', () async {
        await store.enqueue(out('fresh'));
        expect(await store.hasPendingOutbound(), isTrue);
        await store.removeCompleted(<String>['fresh']);
        await store.enqueue(out('held', sentAt: clock.nowMs, sendAttempts: 1));
        expect(await store.dequeueReady(cooldown: const Duration(seconds: 60)), isEmpty);
        expect(await store.hasPendingOutbound(), isTrue);
      });
    });

    // AM-3011 — the SUBMITTED TTL sweep. Without it `cp_outbound_events` only
    // grows: `dequeueReady` never re-selects a submitted row, so nothing else
    // in the interface can ever delete one.
    group('deleteSubmittedBefore (SUBMITTED TTL sweep)', () {
      /// Enqueues [eventId] and walks it to SUBMITTED through the real
      /// transition, stamped at [sentAt].
      Future<void> seedSubmitted(String eventId, {required int sentAt, int createdAt = 1}) async {
        await store.enqueue(out(eventId, createdAt: createdAt));
        await store.updateOutboundStatus(eventId, EventStatus.sent, sentAt: sentAt, sendAttempts: 1);
      }

      test('deletes submitted rows older than the cutoff and keeps younger ones', () async {
        await seedSubmitted('old', sentAt: 1000);
        await seedSubmitted('boundary', sentAt: 2000);
        await seedSubmitted('young', sentAt: 3000);

        expect(await store.deleteSubmittedBefore(2000), 1);
        expect(await store.hasOutboundEvent('old'), isFalse);
        // The boundary is exclusive: a row stamped exactly at the cutoff stays.
        expect(await store.hasOutboundEvent('boundary'), isTrue);
        expect(await store.hasOutboundEvent('young'), isTrue);
      });

      test('never touches a PENDING row, however old', () async {
        await store.enqueue(out('pending', createdAt: 1));
        await store.enqueue(out('failed', createdAt: 1));
        // `failed` stores PENDING (AM-2559), so it must survive too.
        await store.updateOutboundStatus('failed', EventStatus.failed, sentAt: 1, sendAttempts: 3);

        expect(await store.deleteSubmittedBefore(farFutureMs), 0);
        expect(await readyIds(), unorderedEquals(<String>['pending', 'failed']));
      });

      test('ages a submitted row with no sentAt on its createdAt, so no row is immortal', () async {
        await store.enqueue(out('no-stamp', createdAt: 1000));
        // `sentAt` is optional on updateOutboundStatus — a row can reach
        // SUBMITTED without one.
        await store.updateOutboundStatus('no-stamp', EventStatus.sent);

        expect(await store.deleteSubmittedBefore(1001), 1);
        expect(await store.hasOutboundEvent('no-stamp'), isFalse);
      });

      // `sentAt` is the batch endpoint's own timestamp, stored verbatim and
      // never validated. A `0` sentinel or a seconds-epoch value must not make
      // a row the device created moments ago read as decades old: sweeping a
      // row that is still genuinely in flight means its ACK finds nothing,
      // `onDelivered` never runs, and the message sits on one tick forever.
      // Note on what guards what: the `createdAt` floor is what rejects this
      // row. `NULLIF(sent_at, 0)` is belt-and-braces beside it and is NOT
      // independently observable through this interface — with the floor in
      // place, every outcome is the same with or without it. It stays because
      // it states the intent at the point the age is computed, but do not
      // read this case as proof of it.
      test('a sentAt of 0 does not make a freshly created row read as 1970', () async {
        await store.enqueue(out('zero-stamp', createdAt: 9000));
        await store.updateOutboundStatus('zero-stamp', EventStatus.sent, sentAt: 0, sendAttempts: 1);

        // A cutoff well past the epoch but below createdAt must spare it.
        expect(await store.deleteSubmittedBefore(8999), 0);
        expect(await store.hasOutboundEvent('zero-stamp'), isTrue);
        // And it still ages normally once createdAt is behind the cutoff.
        expect(await store.deleteSubmittedBefore(9001), 1);
      });

      test('createdAt is a floor: a bogus old sentAt cannot age a freshly created row', () async {
        // A server answering in SECONDS rather than milliseconds — a plausible
        // bug, and one the client cannot detect from the value alone.
        await store.enqueue(out('seconds-epoch', createdAt: 9000));
        await store.updateOutboundStatus('seconds-epoch', EventStatus.sent, sentAt: 9, sendAttempts: 1);

        expect(await store.deleteSubmittedBefore(8999), 0, reason: 'createdAt=9000 is newer than the cutoff');
        expect(await store.hasOutboundEvent('seconds-epoch'), isTrue);
      });

      test('a non-positive limit deletes nothing; limit bounds one pass and a second pass finishes it', () async {
        for (int i = 0; i < 5; i++) {
          await seedSubmitted('s-$i', sentAt: 1000 + i);
        }
        expect(await store.deleteSubmittedBefore(farFutureMs, limit: 0), 0);
        expect(await store.deleteSubmittedBefore(farFutureMs, limit: -1), 0);

        expect(await store.deleteSubmittedBefore(farFutureMs, limit: 2), 2);
        expect(await store.deleteSubmittedBefore(farFutureMs, limit: 2), 2);
        expect(await store.deleteSubmittedBefore(farFutureMs, limit: 2), 1);
        expect(await store.deleteSubmittedBefore(farFutureMs, limit: 2), 0);
        for (int i = 0; i < 5; i++) {
          expect(await store.hasOutboundEvent('s-$i'), isFalse, reason: 's-$i');
        }
      });

      test('a sweep survives a reopen and leaves the queue usable', () async {
        await seedSubmitted('gone', sentAt: 1000);
        await store.enqueue(out('stays', createdAt: 1));
        expect(await store.deleteSubmittedBefore(farFutureMs), 1);

        await reopen();
        expect(await store.hasOutboundEvent('gone'), isFalse);
        expect(await readyIds(), <String>['stays']);
      });
    });

    group('replace-by-key and cancel-by-metadata (required members)', () {
      test('enqueue only appends: two pending rows with the same key both remain', () async {
        await store.enqueue(out('first', replaceKey: 'k', createdAt: 1));
        await store.enqueue(out('second', replaceKey: 'k', createdAt: 2));
        expect(await readyIds(), <String>['first', 'second']);
        expect(
          (await store.findReplaceableByKey('k', 'peer-1')).map((OutboundEntry e) => e.eventId),
          unorderedEquals(<String>['first', 'second']),
        );
      });

      test('findReplaceableByKey returns exactly the pending rows for that key and recipient, with their createdAt', () async {
        await store.enqueue(out('hit', replaceKey: 'k', createdAt: 7));
        await store.enqueue(out('hit-capped', replaceKey: 'k', sendAttempts: 9, sentAt: clock.nowMs, createdAt: 8));
        await store.enqueue(out('sent', replaceKey: 'k'));
        await store.enqueue(out('other-peer', replaceKey: 'k', to: 'peer-2'));
        await store.enqueue(out('other-key', replaceKey: 'K'));
        await store.enqueue(out('no-key'));
        await store.updateOutboundStatus('sent', EventStatus.sent, sentAt: 1, sendAttempts: 1);
        final List<OutboundEntry> found = await store.findReplaceableByKey('k', 'peer-1');
        expect(<String, int>{for (final OutboundEntry e in found) e.eventId: e.createdAt}, <String, int>{'hit': 7, 'hit-capped': 8});
        expect(await store.findReplaceableByKey('absent', 'peer-1'), isEmpty);
      });

      test('findPendingEventIdsByMetadata finds every pending row of a logical send, across recipients', () async {
        await store.enqueue(out('a', to: 'peer-1', metadata: <String, dynamic>{'messageId': 'm-1'}));
        await store.enqueue(out('b', to: 'peer-2', metadata: <String, dynamic>{'messageId': 'm-1'}, sendAttempts: 9));
        await store.enqueue(out('sent', metadata: <String, dynamic>{'messageId': 'm-1'}));
        await store.enqueue(out('other', metadata: <String, dynamic>{'messageId': 'm-2'}));
        await store.enqueue(out('other-key', metadata: <String, dynamic>{'chatId': 'm-1'}));
        await store.enqueue(out('no-meta'));
        await store.updateOutboundStatus('sent', EventStatus.sent, sentAt: 1, sendAttempts: 1);
        expect(await store.findPendingEventIdsByMetadata('messageId', 'm-1'), unorderedEquals(<String>['a', 'b']));
      });

      test('findPendingEventIdsByMetadata matches exactly: case, SQL wildcards, types and nesting', () async {
        await store.enqueue(
          out(
            'row',
            metadata: <String, dynamic>{
              'id': 'a_b%',
              'num': 5,
              'flag': true,
              'nothing': null,
              'nested': <String, dynamic>{'id': 'inner'},
              'uni': 'ü/é',
              'empty': '',
            },
          ),
        );
        await store.enqueue(out('plain', metadata: <String, dynamic>{'id': 'axbz'}));
        expect(await store.findPendingEventIdsByMetadata('id', 'a_b%'), <String>['row'], reason: '_ and % in the query are literal');
        expect(await store.findPendingEventIdsByMetadata('id', 'A_B%'), isEmpty, reason: 'case-sensitive');
        expect(await store.findPendingEventIdsByMetadata('id', 'axbz'), <String>['plain'], reason: '_ and % in a stored value are literal');
        expect(await store.findPendingEventIdsByMetadata('num', '5'), isEmpty, reason: 'type-strict');
        expect(await store.findPendingEventIdsByMetadata('flag', 'true'), isEmpty);
        expect(await store.findPendingEventIdsByMetadata('nothing', 'null'), isEmpty);
        expect(await store.findPendingEventIdsByMetadata('id', 'inner'), isEmpty, reason: 'nested maps are not searched');
        expect(await store.findPendingEventIdsByMetadata('uni', 'ü/é'), <String>['row']);
        expect(await store.findPendingEventIdsByMetadata('empty', ''), <String>['row']);
      });

      test('findPendingEventIdsByMetadata finds a value JSON escapes, and only that value', () async {
        // Stored metadata is JSON, where these characters are escaped
        // (O"Reilly is stored as O\"Reilly): an exact lookup still finds the row.
        const Map<String, String> valueByEventId = <String, String>{
          'dquote': 'O"Reilly',
          'backslash': r'C:\temp\x',
          'newline': 'line1\nline2',
          'tab': 'a\tb',
          'nul': 'v\u0000w',
          'lone-surrogate': 'x\ud800y',
          'squote': "O'Reilly",
          'wildcards': '50%_off',
          'mixed': '"\\\'%_\n',
        };
        for (final MapEntry<String, String> e in valueByEventId.entries) {
          await store.enqueue(out(e.key, metadata: <String, dynamic>{'messageId': e.value}));
        }
        // One comparison over every value, so a failure names all the rows missed.
        expect(
          <String, List<String>>{
            for (final MapEntry<String, String> e in valueByEventId.entries)
              e.key: await store.findPendingEventIdsByMetadata('messageId', e.value),
          },
          <String, List<String>>{
            for (final String eventId in valueByEventId.keys) eventId: <String>[eventId],
          },
        );

        // Near misses: the escaped spelling itself, a case change, a prefix,
        // a value cut at the escaped character, and bare LIKE wildcards.
        const List<String> nearMisses = <String>[
          r'O\"Reilly',
          'O"reilly',
          'O"',
          r'C:\\temp\\x',
          r'line1\nline2',
          'line1',
          'v',
          'x',
          '50%',
          '%',
          '_',
        ];
        expect(
          <String, List<String>>{
            for (final String nearMiss in nearMisses) nearMiss: await store.findPendingEventIdsByMetadata('messageId', nearMiss),
          },
          <String, List<String>>{for (final String nearMiss in nearMisses) nearMiss: <String>[]},
        );
      });
    });

    group('outbound seqno counters', () {
      test('first allocation is 1, then contiguous, per recipient, case-sensitive', () async {
        expect(<int>[await store.allocateSeqno('r'), await store.allocateSeqno('r'), await store.allocateSeqno('r')], <int>[1, 2, 3]);
        expect(await store.allocateSeqno('R'), 1);
        expect(await store.allocateSeqno('other'), 1);
        expect(await store.allocateSeqno('r'), 4);
      });

      test('allocation is atomic under concurrency', () async {
        final List<int> values = await Future.wait(<Future<int>>[for (int i = 0; i < 20; i++) store.allocateSeqno('r')]);
        expect(values.toSet(), <int>{for (int i = 1; i <= 20; i++) i});
      });

      test('counters are independent of outbound rows', () async {
        expect(await store.allocateSeqno('r'), 1);
        await store.enqueue(out('o', to: 'r', seqno: 1));
        await store.removeCompleted(<String>['o']);
        expect(await store.allocateSeqno('r'), 2);
      });
    });

    group('inbound seqno', () {
      test('an unknown sender reads 0; an increasing update is kept, per sender', () async {
        expect(await store.getLastInboundSeqno('s'), 0);
        await store.updateLastInboundSeqno('s', 3);
        await store.updateLastInboundSeqno('t', 9);
        expect(await store.getLastInboundSeqno('s'), 3);
        await store.updateLastInboundSeqno('s', 5);
        expect(await store.getLastInboundSeqno('s'), 5);
        expect(await store.getLastInboundSeqno('t'), 9);
        expect(await store.getLastInboundSeqno('S'), 0, reason: 'case-sensitive');
        await store.updateLastInboundSeqno('big', farFutureMs);
        expect(await store.getLastInboundSeqno('big'), farFutureMs);
      });

      test('updateLastInboundSeqno is last-seen, not a high-water mark: a lower value replaces the stored one (AM-2559)', () async {
        // A peer that reinstalls restarts at 1; the watermark follows it, or
        // every later message from that peer would read as out of sequence.
        await store.updateLastInboundSeqno('s', 40);
        await store.updateLastInboundSeqno('s', 1);
        expect(await store.getLastInboundSeqno('s'), 1);
        await store.updateLastInboundSeqno('s', 2);
        expect(await store.getLastInboundSeqno('s'), 2);
      });

      test('inbound seqnos and outbound seqno counters are separate namespaces', () async {
        expect(await store.allocateSeqno('x'), 1);
        expect(await store.getLastInboundSeqno('x'), 0);
        await store.updateLastInboundSeqno('y', 9);
        expect(await store.allocateSeqno('y'), 1);
      });
    });

    // ── Inbound ─────────────────────────────────────────────────────────

    group('inbound rows', () {
      test('a stored entry reads back pending with every field and no retry state', () async {
        final InboundEntry entry = inb(
          'i-1',
          timestamp: 55,
          from: 'sender-ä',
          eventName: 'contract_message',
          rawData: 'raw 🌍 \u0000 end',
          seqno: 7,
          isBusy: true,
          encryptionType: 'pairwise',
          cleartextChatId: 'chat-1',
        );
        await store.storeInbound(entry);
        final InboundEntry byId = (await store.getInboundById('i-1'))!;
        expectInboundFields(byId, entry);
        expect(byId.status, InboundEntryStatus.pending);
        expect(byId.attempts, 0);
        expect(byId.nextAttemptAt, isNull);
        expect(byId.lastError, isNull);
        expectInboundFields((await store.getPendingInbound()).single, entry);
      });

      test('storeInbound keeps a non-pending status and the retry fields verbatim (AM-2559)', () async {
        // The pipe stores pending rows with no retry state; an import or a
        // restore carries rows mid-lifecycle, and nothing may be silently
        // dropped on the way in. (The retry fields used to be.)
        const InboundEntry midRetry = InboundEntry(
          eventId: 'i-retry',
          eventName: 'contract_message',
          rawData: 'r',
          senderAddr: 'sender-1',
          timestamp: 7,
          status: InboundEntryStatus.pending,
          attempts: 2,
          nextAttemptAt: 777,
          lastError: 'boom',
        );
        const InboundEntry claimed = InboundEntry(
          eventId: 'i-claimed',
          eventName: 'contract_message',
          rawData: 'r',
          senderAddr: 'sender-1',
          timestamp: 8,
          status: InboundEntryStatus.processing,
        );
        await store.storeInbound(midRetry);
        await store.storeInbound(claimed);
        final InboundEntry retry = (await store.getInboundById('i-retry'))!;
        expect(
          <Object?>[retry.status, retry.attempts, retry.nextAttemptAt, retry.lastError],
          <Object?>[InboundEntryStatus.pending, 2, 777, 'boom'],
        );
        expect(await pendingIds(nowMs: 776), isEmpty, reason: 'the stored backoff is honoured');
        expect(await pendingIds(nowMs: 777), <String>['i-retry']);
        expect((await store.getInboundById('i-claimed'))!.status, InboundEntryStatus.processing);
        expect(await store.markProcessing('i-claimed'), isFalse, reason: 'a stored processing row is already claimed');
      });

      test('equal timestamps: numbered rows precede null-seqno rows, whatever order they were stored in (AM-2559)', () async {
        await store.storeInbound(inb('plain', timestamp: 5));
        await store.storeInbound(inb('s2', seqno: 2, timestamp: 5));
        await store.storeInbound(inb('s1', seqno: 1, timestamp: 5));
        expect(await pendingIds(), <String>['s1', 's2', 'plain']);
      });

      test('equal timestamps: the seqno tie-break is global across senders (AM-2559)', () async {
        await store.storeInbound(inb('b2', from: 'sender-b', seqno: 2, timestamp: 5));
        await store.storeInbound(inb('a1', from: 'sender-a', seqno: 1, timestamp: 5));
        await store.storeInbound(inb('b1', from: 'sender-b', seqno: 1, timestamp: 5));
        expect(await pendingIds(), <String>['a1', 'b1', 'b2']);
      });

      test('getInboundById is null for an id never stored (required member)', () async {
        expect(await store.getInboundById('never'), isNull);
      });

      test('storing an id that is already retained changes nothing: first write wins', () async {
        await store.storeInbound(inb('dup', rawData: 'first', timestamp: 1));
        await store.storeInbound(inb('dup', rawData: 'second', timestamp: 2));
        expect((await store.getInboundById('dup'))!.rawData, 'first');
        expect((await store.getInboundById('dup'))!.timestamp, 1);

        await seedInbound('claimed', InboundEntryStatus.processing);
        await store.storeInbound(inb('claimed'));
        expect(await statusOf('claimed'), InboundEntryStatus.processing, reason: 'never reset to pending');

        await seedInbound('retry', InboundEntryStatus.processing);
        await store.markRetryable('retry', attempts: 2, nextAttemptAt: 5000, lastError: 'boom');
        await store.storeInbound(inb('retry'));
        final InboundEntry retry = (await store.getInboundById('retry'))!;
        expect(<Object?>[retry.attempts, retry.nextAttemptAt, retry.lastError], <Object?>[2, 5000, 'boom']);

        await seedInbound('quarantined', InboundEntryStatus.failed);
        await store.storeInbound(inb('quarantined'));
        expect(await statusOf('quarantined'), InboundEntryStatus.failed);
      });

      test('getPendingInbound returns only pending rows, oldest timestamp first, and claims nothing', () async {
        await store.storeInbound(inb('t3', timestamp: 3));
        await store.storeInbound(inb('t1', timestamp: 1));
        await store.storeInbound(inb('t2', timestamp: 2));
        await seedInbound('processing', InboundEntryStatus.processing, timestamp: 0);
        await seedInbound('processed', InboundEntryStatus.processed, timestamp: 0);
        await seedInbound('acked', InboundEntryStatus.acked, timestamp: 0);
        await seedInbound('failed', InboundEntryStatus.failed, timestamp: 0);
        expect(await pendingIds(), <String>['t1', 't2', 't3']);
        expect(await pendingIds(), <String>['t1', 't2', 't3'], reason: 'read-only');
        expect(await pendingIds(nowMs: farFutureMs), <String>['t1', 't2', 't3']);
      });

      test('equal timestamps order the numbered rows by seqno', () async {
        await store.storeInbound(inb('s9', timestamp: 5, seqno: 9));
        await store.storeInbound(inb('null', timestamp: 5));
        await store.storeInbound(inb('s8', timestamp: 5, seqno: 8));
        await store.storeInbound(inb('s10', timestamp: 5, seqno: 10));
        await store.storeInbound(inb('later', timestamp: 6, seqno: 1));
        final List<String> ids = await pendingIds();
        expect(ids.where((String id) => id != 'null').toList(), <String>['s8', 's9', 's10', 'later']);
        expect(ids.indexOf('null'), lessThan(ids.indexOf('later')), reason: 'oldest timestamp first still holds');
      });

      test('limit applies after the nowMs filter', () async {
        await store.storeInbound(inb('t1', timestamp: 1));
        await store.storeInbound(inb('t2', timestamp: 2));
        await store.storeInbound(inb('t3', timestamp: 3));
        expect(await pendingIds(limit: 2), <String>['t1', 't2']);
        expect(await store.markProcessing('t1'), isTrue);
        await store.markRetryable('t1', attempts: 1, nextAttemptAt: 1000, lastError: 'later');
        expect(await pendingIds(limit: 2, nowMs: 999), <String>['t2', 't3']);
      });

      test('nowMs: a retry is held back until nextAttemptAt (inclusive); a null nowMs returns it anyway', () async {
        await store.storeInbound(inb('r', timestamp: 1));
        await store.storeInbound(inb('plain', timestamp: 2));
        expect(await store.markProcessing('r'), isTrue);
        await store.markRetryable('r', attempts: 1, nextAttemptAt: 500, lastError: 'e');
        expect(await pendingIds(nowMs: 499), <String>['plain']);
        expect(await pendingIds(nowMs: 500), <String>['r', 'plain'], reason: 'keeps its timestamp position');
        expect(await pendingIds(nowMs: 501), <String>['r', 'plain']);
        expect(await pendingIds(), <String>['r', 'plain']);
        expect(await pendingIds(nowMs: 0), <String>['plain']);
      });

      test('the store clock plays no part in getPendingInbound', () async {
        await store.storeInbound(inb('r', timestamp: 1));
        expect(await store.markProcessing('r'), isTrue);
        await store.markRetryable('r', attempts: 1, nextAttemptAt: 500, lastError: 'e');
        clock.nowMs = farFutureMs;
        expect(await pendingIds(nowMs: 499), isEmpty);
      });

      test('getInboundById reports every lifecycle state, and fields survive every transition', () async {
        final InboundEntry original = inb(
          'x',
          timestamp: 9,
          seqno: 3,
          isBusy: true,
          encryptionType: 'group',
          cleartextChatId: 'chat-9',
          rawData: 'payload',
        );
        await store.storeInbound(original);
        expect(await statusOf('x'), InboundEntryStatus.pending);
        expect(await store.markProcessing('x'), isTrue);
        expect(await statusOf('x'), InboundEntryStatus.processing);
        expectInboundFields((await store.getInboundById('x'))!, original);
        await store.markDispatched('x');
        expect(await statusOf('x'), InboundEntryStatus.processed);
        expectInboundFields((await store.getInboundById('x'))!, original);
        await store.markAcked('x');
        expect(await statusOf('x'), InboundEntryStatus.acked);
        expectInboundFields((await store.getInboundById('x'))!, original);
        expect(await store.requeueInFlight(), 1);
        expect(await statusOf('x'), InboundEntryStatus.pending);
        expect(await store.markProcessing('x'), isTrue);
        await store.markRetryable('x', attempts: 2, nextAttemptAt: 7, lastError: 'retry');
        expectInboundFields((await store.getInboundById('x'))!, original);
        expect(await store.markProcessing('x'), isTrue);
        await store.markQuarantined('x', lastError: 'dead');
        final InboundEntry quarantined = (await store.getInboundById('x'))!;
        expectInboundFields(quarantined, original);
        expect(quarantined.status, InboundEntryStatus.failed);
        expect(quarantined.lastError, 'dead');
        expect(quarantined.attempts, 2, reason: 'quarantine keeps the attempt count');
      });
    });

    group('inbound state machine', () {
      test('markProcessing claims a pending row exactly once', () async {
        await store.storeInbound(inb('p'));
        expect(await store.markProcessing('p'), isTrue);
        expect(await store.markProcessing('p'), isFalse);
        expect(await statusOf('p'), InboundEntryStatus.processing);
        expect(await pendingIds(), isEmpty);
        expect(await store.markProcessing('never'), isFalse);
        expect(await store.getInboundById('never'), isNull, reason: 'a failed claim creates no row');
      });

      test('markProcessing refuses processed, acked and failed rows', () async {
        for (final InboundEntryStatus status in <InboundEntryStatus>[
          InboundEntryStatus.processed,
          InboundEntryStatus.acked,
          InboundEntryStatus.failed,
        ]) {
          await seedInbound(status.name, status);
          expect(await store.markProcessing(status.name), isFalse, reason: status.name);
          expect(await statusOf(status.name), status, reason: status.name);
        }
      });

      test('a claim changes only the status: a retried row keeps attempts, nextAttemptAt and lastError', () async {
        await seedInbound('r', InboundEntryStatus.processing);
        await store.markRetryable('r', attempts: 1, nextAttemptAt: 500, lastError: 'e'); // already due
        expect(await store.markProcessing('r'), isTrue);
        final InboundEntry claimed = (await store.getInboundById('r'))!;
        expect(
          <Object?>[claimed.status, claimed.attempts, claimed.nextAttemptAt, claimed.lastError],
          <Object?>[InboundEntryStatus.processing, 1, 500, 'e'],
        );
      });

      test('concurrent claims of one row: exactly one wins', () async {
        await store.storeInbound(inb('race'));
        final List<bool> results = await Future.wait(<Future<bool>>[for (int i = 0; i < 10; i++) store.markProcessing('race')]);
        expect(results.where((bool won) => won), hasLength(1));
      });

      test('markProcessingMany claims exactly the pending ids, and leaves the rest alone', () async {
        await store.storeInbound(inb('many-1'));
        await store.storeInbound(inb('many-2'));
        await store.storeInbound(inb('many-3'));
        await store.storeInbound(inb('untouched'));
        await seedInbound('done', InboundEntryStatus.processed);
        expect(await store.markProcessing('many-2'), isTrue);
        final Set<String> claimed = await store.markProcessingMany(<String>['many-1', 'many-2', 'many-3', 'done', 'missing']);
        expect(claimed, <String>{'many-1', 'many-3'});
        expect(await statusOf('many-1'), InboundEntryStatus.processing);
        expect(await statusOf('untouched'), InboundEntryStatus.pending);
        expect(await statusOf('done'), InboundEntryStatus.processed);
        expect(await store.markProcessingMany(<String>[]), isEmpty);
      });

      test('overlapping concurrent markProcessingMany calls never claim an id twice', () async {
        for (int i = 0; i < 20; i++) {
          await store.storeInbound(inb('c-$i', timestamp: i));
        }
        final List<Set<String>> results = await Future.wait(<Future<Set<String>>>[
          store.markProcessingMany(<String>[for (int i = 0; i < 15; i++) 'c-$i']),
          store.markProcessingMany(<String>[for (int i = 5; i < 20; i++) 'c-$i']),
        ]);
        expect(results[0].intersection(results[1]), isEmpty);
        expect(results[0].union(results[1]), <String>{for (int i = 0; i < 20; i++) 'c-$i'});
      });

      test('markProcessingMany claims a full inbound batch (100+ ids) in one call', () async {
        final List<String> ids = <String>[for (int i = 0; i < 150; i++) 'b-$i'];
        for (final String id in ids) {
          await store.storeInbound(inb(id));
        }
        expect(await store.markProcessingMany(ids), ids.toSet());
      });

      test('markProcessed and markFailed delete a processing row, and do nothing to any other state', () async {
        for (final Future<void> Function(String) terminal in <Future<void> Function(String)>[store.markProcessed, store.markFailed]) {
          await clearAll(store);
          await seedInbound('processing', InboundEntryStatus.processing);
          await terminal('processing');
          expect(await store.getInboundById('processing'), isNull);
          for (final InboundEntryStatus kept in <InboundEntryStatus>[
            InboundEntryStatus.pending,
            InboundEntryStatus.processed,
            InboundEntryStatus.acked,
            InboundEntryStatus.failed,
          ]) {
            await seedInbound('k-${kept.name}', kept);
            await terminal('k-${kept.name}');
            expect(await statusOf('k-${kept.name}'), kept, reason: kept.name);
          }
        }
      });

      // markDispatched on an acked row is unspecified (see the header).
      test('markDispatched keeps a processing row as processed, and is a no-op on pending and failed rows', () async {
        await seedInbound('d', InboundEntryStatus.processing);
        await store.markDispatched('d');
        expect(await statusOf('d'), InboundEntryStatus.processed);
        expect(await store.markProcessing('d'), isFalse);
        for (final InboundEntryStatus kept in <InboundEntryStatus>[InboundEntryStatus.pending, InboundEntryStatus.failed]) {
          await seedInbound('k-${kept.name}', kept);
          await store.markDispatched('k-${kept.name}');
          expect(await statusOf('k-${kept.name}'), kept, reason: kept.name);
        }
      });

      test('markDispatchedMany behaves as markDispatched for each id', () async {
        await seedInbound('a', InboundEntryStatus.processing);
        await seedInbound('b', InboundEntryStatus.processing);
        await seedInbound('failed', InboundEntryStatus.failed);
        await seedInbound('pend', InboundEntryStatus.pending);
        await seedInbound('outside', InboundEntryStatus.processing);
        await store.markDispatchedMany(<String>['a', 'b', 'a', 'failed', 'pend', 'missing']);
        expect(await statusOf('a'), InboundEntryStatus.processed);
        expect(await statusOf('b'), InboundEntryStatus.processed);
        expect(await statusOf('failed'), InboundEntryStatus.failed);
        expect(await statusOf('pend'), InboundEntryStatus.pending);
        expect(await statusOf('outside'), InboundEntryStatus.processing, reason: 'not in the list');
        await store.markDispatchedMany(<String>[]);
      });

      test('deleteDispatched deletes dispatched rows, acked or not, counts them, and spares everything else', () async {
        await seedInbound('processed', InboundEntryStatus.processed);
        // Dispatched, then acked. An acked row that was never dispatched is
        // left unspecified (see the header).
        await seedInbound('acked', InboundEntryStatus.processed);
        await store.markAcked('acked');
        await seedInbound('pending', InboundEntryStatus.pending);
        await seedInbound('processing', InboundEntryStatus.processing);
        await seedInbound('failed', InboundEntryStatus.failed);
        await seedInbound('retry', InboundEntryStatus.processing);
        await store.markRetryable('retry', attempts: 1, nextAttemptAt: farFutureMs, lastError: 'e');
        expect(await store.deleteDispatched(), 2);
        expect(await store.getInboundById('processed'), isNull);
        expect(await store.getInboundById('acked'), isNull);
        for (final String kept in <String>['pending', 'processing', 'failed', 'retry']) {
          expect(await store.getInboundById(kept), isNotNull, reason: kept);
        }
        expect(await store.deleteDispatched(), 0);
      });

      test('markCommitted deletes an in-flight row (processing, processed, acked) and spares pending and failed', () async {
        for (final InboundEntryStatus inFlight in <InboundEntryStatus>[
          InboundEntryStatus.processing,
          InboundEntryStatus.processed,
          InboundEntryStatus.acked,
        ]) {
          await seedInbound('c-${inFlight.name}', inFlight);
          await store.markCommitted('c-${inFlight.name}');
          expect(await store.getInboundById('c-${inFlight.name}'), isNull, reason: inFlight.name);
        }
        await seedInbound('pending', InboundEntryStatus.pending);
        await seedInbound('failed', InboundEntryStatus.failed);
        await store.markCommitted('pending');
        await store.markCommitted('failed');
        await store.markCommitted('missing');
        expect(await statusOf('pending'), InboundEntryStatus.pending);
        expect(await statusOf('failed'), InboundEntryStatus.failed);
      });

      test('requeueInFlight returns every in-flight row to pending, counts them, and keeps attempts', () async {
        await seedInbound('processing', InboundEntryStatus.processing);
        await seedInbound('processed', InboundEntryStatus.processed);
        await seedInbound('acked', InboundEntryStatus.acked);
        await seedInbound('pending', InboundEntryStatus.pending);
        await seedInbound('failed', InboundEntryStatus.failed);
        await seedInbound('retried', InboundEntryStatus.processing);
        await store.markRetryable('retried', attempts: 3, nextAttemptAt: 0, lastError: 'e');
        expect(await store.markProcessing('retried'), isTrue);
        expect(await store.requeueInFlight(), 4);
        for (final String id in <String>['processing', 'processed', 'acked', 'pending', 'retried']) {
          expect(await statusOf(id), InboundEntryStatus.pending, reason: id);
        }
        expect(await statusOf('failed'), InboundEntryStatus.failed);
        expect((await store.getInboundById('retried'))!.attempts, 3, reason: 'the retry budget survives a crash');
        expect(await store.requeueInFlight(), 0);
        expect(await store.markProcessing('processed'), isTrue, reason: 'claimable again');
      });

      test('poison cap: a row requeued $maxRequeues times is quarantined on the next in-flight requeue', () async {
        await store.storeInbound(inb('stuck'));
        for (int cycle = 0; cycle < maxRequeues; cycle++) {
          expect(await store.markProcessing('stuck'), isTrue, reason: 'cycle $cycle');
          expect(await store.requeueInFlight(), 1, reason: 'cycle $cycle');
          expect(await statusOf('stuck'), InboundEntryStatus.pending, reason: 'cycle $cycle');
        }
        expect(await store.markProcessing('stuck'), isTrue);
        expect(await store.requeueInFlight(), 0, reason: 'a quarantined row is not counted');
        final InboundEntry stuck = (await store.getInboundById('stuck'))!;
        expect(stuck.status, InboundEntryStatus.failed);
        expect(stuck.lastError, isNotNull);
      });

      test('markAcked moves processing or processed to acked, and does nothing to pending, failed or acked rows', () async {
        await seedInbound('from-processing', InboundEntryStatus.processing);
        await seedInbound('from-processed', InboundEntryStatus.processed);
        await store.markAcked('from-processing');
        await store.markAcked('from-processed');
        expect(await statusOf('from-processing'), InboundEntryStatus.acked);
        expect(await statusOf('from-processed'), InboundEntryStatus.acked);
        await seedInbound('pending', InboundEntryStatus.pending);
        await seedInbound('failed', InboundEntryStatus.failed);
        await seedInbound('retry', InboundEntryStatus.processing);
        await store.markRetryable('retry', attempts: 1, nextAttemptAt: farFutureMs, lastError: 'e');
        for (final String id in <String>['pending', 'failed', 'retry', 'from-processing']) {
          final InboundEntryStatus? before = await statusOf(id);
          await store.markAcked(id);
          expect(await statusOf(id), before, reason: id);
        }
        await store.markAcked('missing');
        expect(await store.getInboundById('missing'), isNull);
      });

      test('markRetryable returns a processing row to pending with the given retry state, set not incremented', () async {
        await seedInbound('r', InboundEntryStatus.processing);
        await store.markRetryable('r', attempts: 4, nextAttemptAt: 900, lastError: 'first');
        final InboundEntry r = (await store.getInboundById('r'))!;
        expect(<Object?>[r.status, r.attempts, r.nextAttemptAt, r.lastError], <Object?>[InboundEntryStatus.pending, 4, 900, 'first']);
        final InboundEntry returned = (await store.getPendingInbound(nowMs: 900)).single;
        expect(<Object?>[returned.attempts, returned.nextAttemptAt, returned.lastError], <Object?>[4, 900, 'first']);
        expect(await store.markProcessing('r'), isTrue);
        await store.markRetryable('r', attempts: 1, nextAttemptAt: 50, lastError: 'second');
        final InboundEntry again = (await store.getInboundById('r'))!;
        expect(
          <Object?>[again.attempts, again.nextAttemptAt, again.lastError],
          <Object?>[1, 50, 'second'],
          reason: 'overwritten, not accumulated',
        );
      });

      test('markRetryable never touches a row that is not processing — never reviving a quarantined one', () async {
        await seedInbound('retry', InboundEntryStatus.processing);
        await store.markRetryable('retry', attempts: 2, nextAttemptAt: 5000, lastError: 'kept');
        for (final InboundEntryStatus status in <InboundEntryStatus>[
          InboundEntryStatus.processed,
          InboundEntryStatus.acked,
          InboundEntryStatus.failed,
        ]) {
          await seedInbound('k-${status.name}', status);
          await store.markRetryable('k-${status.name}', attempts: 7, nextAttemptAt: 1, lastError: 'nope');
          expect(await statusOf('k-${status.name}'), status, reason: status.name);
        }
        await store.markRetryable('retry', attempts: 7, nextAttemptAt: 1, lastError: 'nope');
        final InboundEntry retry = (await store.getInboundById('retry'))!;
        expect(<Object?>[retry.attempts, retry.nextAttemptAt, retry.lastError], <Object?>[2, 5000, 'kept']);
        expect((await store.getInboundById('k-failed'))!.lastError, 'seeded');
        await store.markRetryable('missing', attempts: 1, nextAttemptAt: 1, lastError: 'x');
        expect(await store.getInboundById('missing'), isNull);
      });

      test('markQuarantined keeps a processing row as failed; otherwise a no-op that never rewrites lastError', () async {
        await seedInbound('q', InboundEntryStatus.processing);
        await store.markQuarantined('q', lastError: 'dead session');
        final InboundEntry q = (await store.getInboundById('q'))!;
        expect(<Object?>[q.status, q.lastError], <Object?>[InboundEntryStatus.failed, 'dead session']);
        await store.markQuarantined('q', lastError: 'second');
        expect((await store.getInboundById('q'))!.lastError, 'dead session');
        for (final InboundEntryStatus status in <InboundEntryStatus>[
          InboundEntryStatus.pending,
          InboundEntryStatus.processed,
          InboundEntryStatus.acked,
        ]) {
          await seedInbound('k-${status.name}', status);
          await store.markQuarantined('k-${status.name}', lastError: 'nope');
          expect(await statusOf('k-${status.name}'), status, reason: status.name);
        }
      });

      test('a failed row is sticky: only deleteQuarantinedBefore (or clear) removes it', () async {
        await seedInbound('f', InboundEntryStatus.failed);
        await store.markProcessed('f');
        await store.markFailed('f');
        await store.markDispatched('f');
        await store.markDispatchedMany(<String>['f']);
        await store.markAcked('f');
        await store.markCommitted('f');
        await store.deleteDispatched();
        await store.requeueInFlight();
        final InboundEntry f = (await store.getInboundById('f'))!;
        expect(<Object?>[f.status, f.lastError], <Object?>[InboundEntryStatus.failed, 'seeded']);
      });

      test('deleteQuarantinedBefore deletes failed rows older than the cutoff (strict), by event timestamp, and counts them', () async {
        await seedInbound('old', InboundEntryStatus.failed, timestamp: 100);
        await seedInbound('at-cutoff', InboundEntryStatus.failed, timestamp: 200);
        await seedInbound('new', InboundEntryStatus.failed, timestamp: 300);
        for (final InboundEntryStatus spared in <InboundEntryStatus>[
          InboundEntryStatus.pending,
          InboundEntryStatus.processing,
          InboundEntryStatus.processed,
          InboundEntryStatus.acked,
        ]) {
          await seedInbound('ancient-${spared.name}', spared, timestamp: 1);
        }
        clock.nowMs = farFutureMs; // the store clock plays no part
        expect(await store.deleteQuarantinedBefore(200), 1);
        expect(await store.getInboundById('old'), isNull);
        expect(await statusOf('at-cutoff'), InboundEntryStatus.failed);
        expect(await statusOf('new'), InboundEntryStatus.failed);
        expect(await store.deleteQuarantinedBefore(200), 0);
        for (final String spared in <String>['pending', 'processing', 'processed', 'acked']) {
          expect(await store.getInboundById('ancient-$spared'), isNotNull, reason: spared);
        }
      });

      test('every per-id transition on an unknown id completes, creates nothing, and leaves other rows alone', () async {
        await seedInbound('bystander', InboundEntryStatus.processing);
        await store.markProcessed('ghost');
        await store.markDispatched('ghost');
        await store.markDispatchedMany(<String>['ghost']);
        await store.markCommitted('ghost');
        await store.markAcked('ghost');
        await store.markFailed('ghost');
        await store.markRetryable('ghost', attempts: 1, nextAttemptAt: 1, lastError: 'e');
        await store.markQuarantined('ghost', lastError: 'e');
        expect(await store.getInboundById('ghost'), isNull);
        expect(await statusOf('bystander'), InboundEntryStatus.processing);
        await store.storeInbound(inb('ghost'));
        expect(await statusOf('ghost'), InboundEntryStatus.pending);
      });
    });

    // ── Dedup ───────────────────────────────────────────────────────────

    group('dedup ledger', () {
      test('isDuplicate is false for anything never stored or recorded, and a pure query', () async {
        expect(await store.isDuplicate('x'), isFalse);
        expect(await store.isDuplicate(''), isFalse);
        expect(await store.isDuplicate('x'), isFalse);
        expect(await store.evictProcessedBefore(farFutureMs), 0, reason: 'querying recorded nothing');
      });

      test('recordProcessed makes an id a duplicate, by exact identity', () async {
        await store.recordProcessed('abc');
        await store.recordProcessed('a_%');
        expect(await store.isDuplicate('abc'), isTrue);
        for (final String other in <String>['ab', 'abcd', 'ABC', 'axc']) {
          expect(await store.isDuplicate(other), isFalse, reason: other);
        }
        expect(await store.isDuplicate('a_%'), isTrue);
        expect(await store.isDuplicate('ab%'), isFalse, reason: 'wildcards are literal');
      });

      test('a retained inbound row is a duplicate in every status, even with no ledger record', () async {
        for (final InboundEntryStatus status in InboundEntryStatus.values) {
          await seedInbound('row-${status.name}', status);
          expect(await store.isDuplicate('row-${status.name}'), isTrue, reason: status.name);
        }
        await store.markCommitted('row-processing');
        expect(await store.isDuplicate('row-processing'), isFalse, reason: 'deleted, and never recorded');
      });

      // Whether a repeat restamps the record is unspecified (see the header).
      test('recordProcessed is idempotent: one record however often an id is recorded', () async {
        final int t = clock.nowMs;
        await store.recordProcessed('x');
        clock.advance(const Duration(seconds: 10));
        await store.recordProcessed('x');
        expect(await store.isDuplicate('x'), isTrue);
        expect(await store.evictProcessedBefore(t), 0, reason: 'a cutoff at the first stamp keeps it');
        expect(await store.evictProcessedBefore(farFutureMs), 1, reason: 'one record, not two');
        expect(await store.isDuplicate('x'), isFalse);
      });

      test('the record is stamped with the store clock: a cutoff at T keeps it, T+1 evicts it', () async {
        final int t = clock.nowMs;
        await store.recordProcessed('x');
        expect(await store.evictProcessedBefore(t), 0);
        expect(await store.isDuplicate('x'), isTrue);
        expect(await store.evictProcessedBefore(t + 1), 1);
        expect(await store.isDuplicate('x'), isFalse);
      });

      test('the ledger outlives the inbound row, and recordProcessed creates no row', () async {
        await store.recordProcessed('ledger-only');
        expect(await store.getInboundById('ledger-only'), isNull);
        expect(await pendingIds(), isEmpty);
        expect(await store.dequeueReady(), isEmpty);
        await seedInbound('both', InboundEntryStatus.processing);
        await store.recordProcessed('both');
        expect(await statusOf('both'), InboundEntryStatus.processing, reason: 'recording leaves the row alone');
        await store.markCommitted('both');
        expect(await store.isDuplicate('both'), isTrue);
      });

      test('storeInboundRecordingProcessed = storeInbound + recordProcessed, stamped with the store clock', () async {
        final int t = clock.nowMs;
        final InboundEntry entry = inb('srp', timestamp: 3, seqno: 2, cleartextChatId: 'chat');
        await store.storeInboundRecordingProcessed(entry);
        expectInboundFields((await store.getInboundById('srp'))!, entry);
        expect(await statusOf('srp'), InboundEntryStatus.pending);
        expect(await store.isDuplicate('srp'), isTrue);
        expect(await store.markProcessing('srp'), isTrue);
        await store.markProcessed('srp');
        expect(await store.isDuplicate('srp'), isTrue, reason: 'the ledger record outlives the row');
        expect(await store.evictProcessedBefore(t), 0);
        expect(await store.evictProcessedBefore(t + 1), 1, reason: 'stamped with the store clock at the call');
        expect(await store.isDuplicate('srp'), isFalse);
      });

      test('a repeated storeInboundRecordingProcessed changes neither the row nor the ledger count', () async {
        await store.storeInboundRecordingProcessed(inb('srp', rawData: 'first'));
        expect(await store.markProcessing('srp'), isTrue);
        clock.advance(const Duration(seconds: 5));
        await store.storeInboundRecordingProcessed(inb('srp', rawData: 'second'));
        final InboundEntry row = (await store.getInboundById('srp'))!;
        expect(<Object?>[row.status, row.rawData], <Object?>[InboundEntryStatus.processing, 'first']);
        expect(await store.evictProcessedBefore(farFutureMs), 1, reason: 'one record, not two');
      });

      test('evictProcessedBefore is strict, counts deletions, and returns 0 when nothing qualifies', () async {
        for (final int at in <int>[100, 200, 300]) {
          clock.nowMs = at;
          await store.recordProcessed('r-$at');
        }
        expect(await store.evictProcessedBefore(0), 0);
        expect(await store.evictProcessedBefore(-5), 0);
        expect(await store.evictProcessedBefore(100), 0);
        expect(await store.evictProcessedBefore(250), 2);
        expect(await store.isDuplicate('r-300'), isTrue);
        expect(await store.evictProcessedBefore(250), 0);
        expect(await store.evictProcessedBefore(farFutureMs), 1);
      });

      test('eviction touches only the ledger; a still-retained row stays a duplicate; re-recording after eviction stamps afresh', () async {
        await store.storeInboundRecordingProcessed(inb('kept'));
        await store.recordProcessed('gone');
        await seedInbound('old-failed', InboundEntryStatus.failed, timestamp: 1);
        await store.enqueue(out('o'));
        expect(await store.evictProcessedBefore(farFutureMs), 2);
        expect(await store.isDuplicate('kept'), isTrue, reason: 'the row is still retained');
        expect(await pendingIds(), <String>['kept']);
        expect(await statusOf('old-failed'), InboundEntryStatus.failed);
        expect(await store.hasOutboundEvent('o'), isTrue);
        expect(await store.isDuplicate('gone'), isFalse);
        clock.nowMs = 5000;
        await store.recordProcessed('gone');
        expect(await store.evictProcessedBefore(5000), 0);
        expect(await store.evictProcessedBefore(5001), 1);
      });
    });

    // ── Maintenance and lifecycle ───────────────────────────────────────

    group('clear', () {
      Future<void> populate() async {
        await store.enqueue(out('queued', replaceKey: 'k', metadata: <String, dynamic>{'m': 'v'}));
        await store.enqueue(out('sent'));
        await store.updateOutboundStatus('sent', EventStatus.sent, sentAt: 1, sendAttempts: 1);
        for (final InboundEntryStatus status in InboundEntryStatus.values) {
          await seedInbound('in-${status.name}', status);
        }
        await store.recordProcessed('ledger');
        await store.allocateSeqno('r');
        await store.allocateSeqno('r');
        await store.updateLastInboundSeqno('s', 9);
      }

      Future<void> expectEmpty() async {
        expect(await store.hasOutboundEvent('queued'), isFalse);
        expect(await store.hasOutboundEvent('sent'), isFalse);
        expect(await store.dequeueReady(), isEmpty);
        expect(await store.findReplaceableByKey('k', 'peer-1'), isEmpty);
        expect(await store.findPendingEventIdsByMetadata('m', 'v'), isEmpty);
        for (final InboundEntryStatus status in InboundEntryStatus.values) {
          expect(await store.getInboundById('in-${status.name}'), isNull, reason: status.name);
        }
        expect(await pendingIds(), isEmpty);
        expect(await store.requeueInFlight(), 0);
        expect(await store.deleteDispatched(), 0);
        expect(await store.deleteQuarantinedBefore(farFutureMs), 0);
        expect(await store.isDuplicate('ledger'), isFalse);
        expect(await store.evictProcessedBefore(farFutureMs), 0);
        expect(await store.allocateSeqno('r'), 1);
        expect(await store.getLastInboundSeqno('s'), 0);
      }

      test('wipes every outbound and inbound row, the ledger and both seqno namespaces', () async {
        await populate();
        await store.clear();
        await expectEmpty();
      });

      test('the store stays usable, and wiped ids can be stored again as fresh rows', () async {
        await populate();
        await store.clear();
        await store.clear();
        await store.storeInbound(inb('in-failed'));
        expect(await statusOf('in-failed'), InboundEntryStatus.pending, reason: 'a fresh row, not a conflict');
        await store.enqueue(out('queued'));
        expect(await readyIds(), <String>['queued']);
        await store.recordProcessed('ledger');
        expect(await store.isDuplicate('ledger'), isTrue);
      });

      test('a re-stored id gets a fresh poison-cap budget', () async {
        await store.storeInbound(inb('stuck'));
        for (int cycle = 0; cycle < maxRequeues; cycle++) {
          expect(await store.markProcessing('stuck'), isTrue);
          await store.requeueInFlight();
        }
        await store.clear();
        await store.storeInbound(inb('stuck'));
        expect(await store.markProcessing('stuck'), isTrue);
        expect(await store.requeueInFlight(), 1);
        expect(await statusOf('stuck'), InboundEntryStatus.pending);
      });

      test('the wipe is durable across reopen', () async {
        await populate();
        await store.clear();
        await reopen();
        await expectEmpty();
      });
    });

    group('lifecycle', () {
      Future<void> populate() async {
        await store.enqueue(out('o'));
        await seedInbound('i', InboundEntryStatus.processing);
        await store.recordProcessed('d');
        expect(await store.allocateSeqno('r'), 1);
      }

      Future<void> expectPopulated({required int nextSeqno}) async {
        expect(await readyIds(), <String>['o']);
        expect(await statusOf('i'), InboundEntryStatus.processing);
        expect(await store.isDuplicate('d'), isTrue);
        expect(await store.allocateSeqno('r'), nextSeqno);
      }

      test('checkpoint, plain or truncating, is data-neutral and leaves the store usable', () async {
        await populate();
        await store.checkpoint();
        await store.checkpoint(truncate: true);
        await expectPopulated(nextSeqno: 2);
        await store.enqueue(out('after'));
        expect(await store.hasOutboundEvent('after'), isTrue);
        await store.removeCompleted(<String>['after']);
        await reopen();
        await expectPopulated(nextSeqno: 3);
      });

      test('configureAutoReclaim toggles are data-neutral, including writes made while enabled', () async {
        await store.configureAutoReclaim(enabled: true);
        await populate();
        for (int i = 0; i < 50; i++) {
          await store.recordProcessed('burst-$i');
        }
        await store.configureAutoReclaim(enabled: false);
        await store.configureAutoReclaim(enabled: false);
        await expectPopulated(nextSeqno: 2);
        await reopen();
        expect(await store.isDuplicate('burst-49'), isTrue);
        await expectPopulated(nextSeqno: 3);
      });
    });

    // ── Durability across close + reopen ────────────────────────────────

    group('durability across reopen', () {
      test('an outbound row keeps every field; a sent row stays stored but never ready', () async {
        await store.enqueue(
          out(
            'full',
            groupId: 'g',
            to: 'peer-ä',
            payload: 'p 🌍 \u0000',
            createdAt: 5,
            priority: Priority.low,
            sendAttempts: 1,
            sentAt: 42,
            metadata: <String, dynamic>{
              'k': 'v',
              'n': <String, dynamic>{'x': 1.5},
            },
            seqno: 3,
            replaceKey: 'rk',
          ),
        );
        await store.enqueue(out('sent', metadata: <String, dynamic>{'k': 'v'}));
        await store.updateOutboundStatus('sent', EventStatus.sent, sentAt: 1, sendAttempts: 1);
        await reopen();
        final OutboundEntry full = (await store.dequeueReady()).single;
        expect(
          <Object?>[
            full.eventId,
            full.groupId,
            full.recipientAddr,
            full.encodedPayload,
            full.createdAt,
            full.priority,
            full.sendAttempts,
            full.sentAt,
            full.seqno,
            full.replaceKey,
            full.status,
          ],
          <Object?>['full', 'g', 'peer-ä', 'p 🌍 \u0000', 5, Priority.low, 1, 42, 3, 'rk', EventStatus.queued],
        );
        expect(full.type, ContractEventTypes.message);
        expect(full.metadata, <String, dynamic>{
          'k': 'v',
          'n': <String, dynamic>{'x': 1.5},
        });
        expect(await store.hasOutboundEvent('sent'), isTrue);
        expect(await store.findPendingEventIdsByMetadata('k', 'v'), <String>['full']);
      });

      test('attempts, the attempt cap and a persisted sentAt (against the reopened clock) survive', () async {
        await store.enqueue(out('capped'));
        await store.enqueue(out('held', sentAt: clock.nowMs, sendAttempts: 1, createdAt: 2));
        await store.incrementSendAttempts('capped');
        await store.incrementSendAttempts('capped');
        await reopen();
        expect(await store.incrementSendAttempts('capped'), 3);
        expect(await readyIds(maxAttempts: 3, cooldown: const Duration(seconds: 10)), isEmpty);
        clock.advance(const Duration(seconds: 11));
        expect(await readyIds(maxAttempts: 3, cooldown: const Duration(seconds: 10)), <String>['held']);
      });

      test("a failed attempt's stamp survives reopen and still holds the row back (AM-2559)", () async {
        await store.enqueue(out('f'));
        await store.incrementSendAttempts('f');
        await reopen();
        const Duration cooldown = Duration(seconds: 60);
        expect(await readyIds(cooldown: cooldown), isEmpty);
        clock.advance(const Duration(seconds: 61));
        expect(await readyIds(cooldown: cooldown), <String>['f']);
      });

      test('seqno counters continue and inbound seqnos keep their last value', () async {
        expect(await store.allocateSeqno('r'), 1);
        expect(await store.allocateSeqno('r'), 2);
        await store.updateLastInboundSeqno('s', 4);
        await store.updateLastInboundSeqno('s', 7);
        await reopen();
        expect(await store.allocateSeqno('r'), 3);
        expect(await store.allocateSeqno('fresh'), 1);
        expect(await store.getLastInboundSeqno('s'), 7);
      });

      test('inbound rows keep every field and their status; retry and quarantine state survive', () async {
        final InboundEntry entry = inb(
          'full',
          timestamp: 9,
          seqno: 2,
          isBusy: true,
          encryptionType: 'e',
          cleartextChatId: 'c',
          rawData: 'r 🌍',
        );
        await store.storeInbound(entry);
        for (final InboundEntryStatus status in InboundEntryStatus.values) {
          await seedInbound('s-${status.name}', status);
        }
        await seedInbound('retry', InboundEntryStatus.processing);
        await store.markRetryable('retry', attempts: 2, nextAttemptAt: 7000, lastError: 'boom');
        await reopen();
        expectInboundFields((await store.getInboundById('full'))!, entry);
        for (final InboundEntryStatus status in InboundEntryStatus.values) {
          expect(await statusOf('s-${status.name}'), status, reason: status.name);
        }
        expect((await store.getInboundById('s-failed'))!.lastError, 'seeded');
        final InboundEntry retry = (await store.getInboundById('retry'))!;
        expect(
          <Object?>[retry.status, retry.attempts, retry.nextAttemptAt, retry.lastError],
          <Object?>[InboundEntryStatus.pending, 2, 7000, 'boom'],
        );
        expect(await pendingIds(nowMs: 6999), isNot(contains('retry')));
        expect(await pendingIds(nowMs: 7000), contains('retry'));
        expect(await store.markProcessing('s-processing'), isFalse, reason: 'still claimed after the restart');
      });

      test('the next instance requeues rows left in flight', () async {
        await seedInbound('processing', InboundEntryStatus.processing);
        await seedInbound('processed', InboundEntryStatus.processed);
        await seedInbound('acked', InboundEntryStatus.acked);
        await reopen();
        expect(await store.requeueInFlight(), 3);
        expect(await pendingIds(), unorderedEquals(<String>['processing', 'processed', 'acked']));
      });

      test('the poison-cap counter is durable: one requeue per session, quarantined on session ${maxRequeues + 1}', () async {
        await store.storeInbound(inb('stuck'));
        for (int session = 0; session < maxRequeues; session++) {
          expect(await store.markProcessing('stuck'), isTrue, reason: 'session $session');
          await reopen();
          expect(await store.requeueInFlight(), 1, reason: 'session $session');
        }
        expect(await store.markProcessing('stuck'), isTrue);
        await reopen();
        expect(await store.requeueInFlight(), 0);
        expect(await statusOf('stuck'), InboundEntryStatus.failed);
      });

      test('ledger records keep their original timestamps, whatever the reopened clock says', () async {
        clock.nowMs = 1000;
        await store.recordProcessed('r');
        await store.storeInboundRecordingProcessed(inb('srp'));
        await store.markCommitted('srp'); // no-op: pending
        expect(await store.markProcessing('srp'), isTrue);
        await store.markProcessed('srp');
        clock.nowMs = farFutureMs;
        await reopen();
        expect(await store.isDuplicate('r'), isTrue);
        expect(await store.isDuplicate('srp'), isTrue);
        expect(await store.evictProcessedBefore(1000), 0);
        expect(await store.evictProcessedBefore(1001), 2);
      });
    });
  });
}

/// Wipes [store] between sub-cases of one test.
Future<void> clearAll(EventStore store) => store.clear();
