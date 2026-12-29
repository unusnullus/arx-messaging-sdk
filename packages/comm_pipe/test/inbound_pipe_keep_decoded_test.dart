import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:comm_pipe/src/store/impl/file_sync.dart';
import 'package:comm_pipe/src/store/impl/event_store_sqlite_schema.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-5301 — content is in the store before the one-time key that decoded it is
/// settled. So whenever the process ends, the next one has it, once and in order.
void main() {
  setUpAll(() => syncFileForTest = (_) async {});
  tearDownAll(() => syncFileForTest = null);

  late Directory dir;
  late String path;

  /// The keys used up so far. They outlive a run, as the key store does.
  late Set<String> used;

  /// The runs that were ended and never came back.
  late List<_Run> ended;

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('comm_pipe_keep_decoded_');
    path = '${dir.path}/event_store.sqlite';
    used = <String>{};
    ended = <_Run>[];
  });
  tearDown(() => dir.delete(recursive: true));

  Future<_Run> open(
    EventCodec codec, {
    FutureOr<bool> Function(EventType, Map<String, dynamic>, String?)? mayKeep = _always,
    bool isDurable = true,
    bool confirms = true,
    bool listens = true,
    Future<bool> Function(String)? wasHandledElsewhere,
    Future<Set<String>> Function(List<String>)? whichHandledElsewhere,
    Future<void> Function(QuarantinedInboundEvent)? beforeQuarantine,
    void Function(QuarantinedInboundEvent)? onQuarantined,
    Future<bool> Function(String)? wasContentCommitted,
    Future<void Function()?> Function()? acquireDecodeLease,
    Duration processInterval = const Duration(hours: 1),
    Clock? clock,
    Clock? storeClock,
  }) async {
    final List<String> log = <String>[];
    final EventStoreSqlite store = await EventStoreSqlite.open(
      dbPath: path,
      clock: storeClock ?? SystemClock(),
      registry: kTestEventTypeRegistry,
      onLog: (LogLevel _, String message) => log.add(message),
    );
    final MockInboundTransport transport = MockInboundTransport();
    final CodecRegistry codecs = CodecRegistry()..register(TestEventTypes.directMessage, codec);
    final MockOutboundTransport outbound = MockOutboundTransport();
    final _Run run = _Run(store, transport, outbound, log);
    run.pipe = InboundPipe(
      transport: transport,
      store: store,
      codecs: codecs,
      dispatcher: run.dispatcher,
      ackOutbound: run.acks = OutboundPipe(
        store: store,
        transport: outbound,
        codecs: codecs..register(EventType.commPipeAck, const _Plain()),
        statusTracker: StatusTracker(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      ),
      clock: clock ?? SystemClock(),
      registry: kTestEventTypeRegistry,
      ackAfterDecode: () => true,
      awaitInboundCommit: (EventType _) => isDurable,
      isDurableContent: (EventType _) => isDurable,
      mayKeepDecoded: mayKeep,
      wasHandledElsewhere: wasHandledElsewhere,
      whichHandledElsewhere: whichHandledElsewhere,
      onQuarantined: (QuarantinedInboundEvent hole) {
        run.holes.add(hole);
        onQuarantined?.call(hole);
      },
      beforeQuarantine: beforeQuarantine,
      wasContentCommitted: wasContentCommitted,
      acquireDecodeLease: acquireDecodeLease,
      onLog: (LogLevel _, String message) => log.add(message),
    );
    if (listens) run.listen(confirms: confirms);
    await run.pipe.start(processInterval: processInterval);
    return run;
  }

  _Keyed codec({_End end = _End.never, String at = 'b', bool isKeyStoreFull = false}) =>
      _Keyed(used, end: end, at: at, isKeyStoreFull: isKeyStoreFull);

  RawInboundEvent raw(String id, [int at = 1]) => RawInboundEvent(
    id: id,
    name: 'direct_message',
    data: '{"text":"text of $id"}',
    senderAddr: 'peer::dev',
    timestamp: 1000 + at,
    cleartextChatId: 'chat',
  );

  Future<void> receive(_Run run, List<String> ids) async {
    for (final (int i, String id) in ids.indexed) {
      run.transport.emit(raw(id, i));
    }
    await _settle();
  }

  Future<void> work(_Run run) async {
    while (await run.pipe.processQueue() > 0) {
      await _settle();
    }
    await _settle();
  }

  int count(String table, [String where = '1']) {
    final sqlite.Database db = sqlite.sqlite3.open(path);
    try {
      return db.select('SELECT COUNT(*) AS n FROM $table WHERE $where').first['n'] as int;
    } finally {
      db.dispose();
    }
  }

  void write(String sql) => sqlite.sqlite3.open(path)
    ..execute(sql)
    ..dispose();

  /// As the host does it: `CommPipe.clearStore`.
  Future<void> wipe(_Run run) async {
    run.pipe.discardRunning();
    await run.store.clear();
  }

  /// [ids] are kept, and the process ends before the host has saved one.
  Future<void> keepAndEnd(List<String> ids) async {
    final _Run run = await open(codec(), confirms: false);
    await receive(run, ids);
    await work(run);
    expect(run.received.map((Envelope e) => (e.id, e.isKept)), <(String, bool)>[for (final String id in ids) (id, true)]);
    // One that was queued while another was being sent would wait for the next run.
    await run.acks.flush();
    run.store.close();
    ended.add(run);
  }

  /// A run that takes in a, b and c and is ended at [end] of b, with the texts it was handed not saved.
  Future<_Run> endedRun(_End end) async {
    final _Keyed keyed = codec(end: end);
    final _Run run = await open(keyed, confirms: false);
    await receive(run, <String>['a', 'b', 'c']);
    if (end == _End.never) {
      await work(run);
    } else {
      unawaited(run.pipe.processQueue());
      await keyed.reached.future;
      await _settle();
    }
    // As after a kill: nothing is tidied up, the files simply stop being written.
    run.store.close();
    ended.add(run);
    return run;
  }

  for (final (_End end, String moment, List<String> decodedAgain) in <(_End, String, List<String>)>[
    (_End.beforeStore, 'after the decode, before the text is stored', <String>['b', 'c']),
    (_End.afterStore, 'after the text is stored, before its key is settled', <String>['c']),
    (_End.afterSettle, 'after its key is settled, before the hand-over', <String>['c']),
    (_End.never, 'after the hand-over, before the host has saved it', <String>[]),
  ]) {
    test('ended $moment: every text comes, once and in order', () async {
      await endedRun(end);

      final _Keyed keyed = codec();
      final _Run next = await open(keyed);
      await work(next);
      expect(next.ids, <String>['a', 'b', 'c']);
      expect(next.received.map((Envelope e) => e.payload['text']), <String>['text of a', 'text of b', 'text of c']);
      expect(keyed.decoded, decodedAgain);
      expect(next.holes, isEmpty);
      expect((count('cp_inbound_events'), count('cp_inbound_parked')), (0, 0));
      await next.close();

      final _Run third = await open(codec());
      await work(third);
      expect(third.received, isEmpty);
      await third.close();
    });
  }

  test('a copy the server sends again after such an end is not decoded, and the text is confirmed to it', () async {
    final _Run first = await endedRun(_End.afterStore);
    expect(used, isNot(contains('b')));
    expect(first.acked, <String>['a']);
    expect(first.ids, <String>['a']);

    final _Keyed keyed = codec();
    final _Run next = await open(keyed);
    await receive(next, <String>['b']);
    await work(next);
    expect(next.ids, <String>['a', 'b', 'c']);
    expect(keyed.decoded, <String>['c']);
    expect(next.acked, <String>['a', 'b', 'c']);
    await next.close();
  });

  test('ten ends in a row, nothing saved in between: only the oldest text is given up, and shown as a hole', () async {
    final List<String> ids = <String>[for (int i = 0; i < 130; i++) 't$i'];
    final _Run first = await open(codec(), confirms: false);
    await receive(first, ids);
    await work(first);
    first.store.close();
    ended.add(first);
    expect(count('cp_inbound_parked'), 130);

    final List<String> holes = <String>[];
    for (int i = 0; i < 10; i++) {
      final _Run run = await open(codec(), confirms: false);
      await work(run);
      holes.addAll(run.holes.map((QuarantinedInboundEvent e) => e.eventId));
      run.store.close();
      ended.add(run);
    }
    expect(holes, <String>['t0']);
    expect(count('cp_inbound_parked'), 129, reason: 'nothing is left of the one given up');

    final _Run last = await open(codec());
    await work(last);
    await work(last);
    expect(last.ids + last.holes.map((QuarantinedInboundEvent e) => e.eventId).toList(), hasLength(129));
    expect(last.ids.toSet(), hasLength(last.ids.length));
    await last.close();
  });

  test('the pipe started again hands over nothing the host still has; what the host gave back comes again', () async {
    final _Run run = await open(codec(), confirms: false);
    await receive(run, <String>['a', 'b']);
    await work(run);
    await run.pipe.start(processInterval: const Duration(hours: 1));
    await work(run);
    expect(run.ids, <String>['a', 'b']);
    expect(run.received.every((Envelope e) => e.isKept && e.awaitsDurableCommit), isTrue);

    await run.pipe.parkDecoded(<Envelope>[run.received.last]);
    await run.pipe.start(processInterval: const Duration(hours: 1));
    await work(run);
    expect(run.ids, <String>['a', 'b', 'b']);
    await run.close();
  });

  test('texts the host saves while the parked ones are looked through come once', () async {
    final _Run run = await open(codec());
    for (int i = 0; i < 60; i++) {
      run.transport.emit(raw('t$i', i));
    }
    // Each start looks through them again, at any moment between a text's hand-over and its confirmation.
    for (int i = 0; i < 40; i++) {
      unawaited(run.pipe.processQueue());
      await Future<void>.delayed(Duration(microseconds: 300 * i));
      await run.pipe.start(processInterval: const Duration(hours: 1));
    }
    await work(run);
    expect(run.ids, <String>[for (int i = 0; i < 60; i++) 't$i']);
    await run.close();
  });

  for (final (String why, FutureOr<bool> Function(EventType, Map<String, dynamic>, String?)? mayKeep, bool isDurable, bool isKeyed)
      in <(String, FutureOr<bool> Function(EventType, Map<String, dynamic>, String?)?, bool, bool)>[
        ('the host is not asked', null, true, true),
        ('the host says no', (EventType _, Map<String, dynamic> _, String? _) => false, true, true),
        ('the host says no after a while', (EventType _, Map<String, dynamic> _, String? _) async => false, true, true),
        ('the host fails to answer', (EventType _, Map<String, dynamic> _, String? _) => throw StateError('?'), true, true),
        ('nobody would confirm it', _always, false, true),
        ('the codec cannot', _always, true, false),
      ]) {
    test('nothing is kept when $why, and the text comes as ever', () async {
      final _Run run = await open(isKeyed ? codec() : const _Plain(), mayKeep: mayKeep, isDurable: isDurable, confirms: false);
      await receive(run, <String>['a', 'b']);
      await work(run);
      expect(run.ids, <String>['a', 'b']);
      expect(run.received.any((Envelope e) => e.isKept), isFalse);
      expect(count('cp_inbound_parked'), 0);
      await run.close();
    });
  }

  test('the host is asked with the type, the payload and the sender', () async {
    final List<Object?> asked = <Object?>[];
    final _Run run = await open(
      codec(),
      mayKeep: (EventType type, Map<String, dynamic> payload, String? sender) {
        asked.addAll(<Object?>[type.wireValue, payload['text'], sender]);
        return Future<bool>.value(true);
      },
    );
    await receive(run, <String>['a']);
    await work(run);
    expect(asked, <Object?>['direct_message', 'text of a', 'peer::dev']);
    expect(run.received.single.isKept, isTrue);
    await run.close();
  });

  test('a store that cannot be written keeps nothing and holds up nothing', () async {
    final _Run run = await open(codec(), confirms: false);
    sqlite.sqlite3.open(path)
      ..execute("CREATE TRIGGER full BEFORE INSERT ON cp_inbound_parked BEGIN SELECT RAISE(FAIL, 'disk full'); END")
      ..dispose();
    await receive(run, <String>['a', 'b']);
    await work(run);
    expect(run.ids, <String>['a', 'b']);
    expect(run.received.any((Envelope e) => e.isKept), isFalse);
    expect(used, <String>{'a', 'b'});
    expect(count('cp_inbound_events', "status = 'PROCESSING'"), 2);
    await run.close();
  });

  test('a text that is stored but whose key cannot be settled is handed over at once', () async {
    final _Run run = await open(codec(isKeyStoreFull: true));
    await receive(run, <String>['a', 'b', 'c']);
    await work(run);
    expect(run.ids, <String>['a', 'b', 'c']);
    expect(run.holes, isEmpty);
    expect((count('cp_inbound_events'), count('cp_inbound_parked')), (0, 0));
    await receive(run, <String>['b']);
    await work(run);
    expect(run.ids, <String>['a', 'b', 'c']);
    await run.close();
  });

  test('a decode that outlives the shutdown leaves the key unused and the text for the next start', () async {
    final _Keyed slow = codec(end: _End.beforeStore);
    final _Run run = await open(slow);
    await receive(run, <String>['a', 'b']);
    unawaited(run.pipe.processQueue());
    await slow.reached.future;
    await run.pipe.shutdown(grace: const Duration(milliseconds: 20));
    slow.goOn.complete();
    await _settle();
    expect(used, <String>{'a'});
    expect(run.ids, <String>['a']);
    expect(count('cp_inbound_events', "status = 'PROCESSING'"), 1);
    run.store.close();

    final _Run next = await open(codec());
    await work(next);
    expect(next.ids, <String>['b']);
    await next.close();
  });

  test('a kept text that nobody listens for comes with the next subscriber', () async {
    final _Run run = await open(codec(), listens: false);
    await receive(run, <String>['a']);
    await work(run);
    run.listen(confirms: true);
    await work(run);
    expect(run.ids, <String>['a']);
    expect(count('cp_inbound_parked'), 0);
    await run.close();
  });

  test('a kept text the host took elsewhere meanwhile is not handed over', () async {
    await endedRun(_End.afterStore);
    final _Run next = await open(codec(), wasHandledElsewhere: (String id) async => id == 'b');
    await work(next);
    expect(next.ids, <String>['a', 'c']);
    expect(count('cp_inbound_parked'), 0);
    await next.close();
  });

  test('a text the host can never save is shown as a hole, once, and gone', () async {
    final _Run run = await open(codec(), confirms: false);
    await receive(run, <String>['a']);
    await work(run);
    await run.pipe.confirmFailed('a', 'malformed');
    await run.pipe.confirmFailed('a', 'malformed');
    expect(await run.pipe.retryKept('a', 'disk full'), isFalse, reason: 'nothing is kept of it');
    expect(run.holes.single.eventId, 'a', reason: 'shown once');
    expect(run.holes.single.cleartextChatId, 'chat');
    await run.close();

    final _Run next = await open(codec());
    await receive(next, <String>['a']);
    await work(next);
    expect(next.ids, isEmpty, reason: 'its id is recorded, so a copy of the server is dropped');
    expect(next.holes, isEmpty);
    expect(count('cp_inbound_parked'), 0);
    await next.close();
  });

  test('one it cannot save now shows its hole and comes again at the next start, until it is saved', () async {
    final _Run full = await open(codec(), confirms: false);
    await receive(full, <String>['a', 'b']);
    await work(full);
    expect(full.received.map((Envelope e) => e.isRetry), <bool>[false, false]);
    for (int i = 0; i < 7; i++) {
      expect(await full.pipe.retryKept('b', 'disk full'), isTrue, reason: 'however often it is told, it is one try');
    }
    await full.pipe.confirmCommitted('a');
    await full.pipe.start(processInterval: const Duration(hours: 1));
    await work(full);
    expect(full.holes.map((QuarantinedInboundEvent e) => e.eventId), <String>['b']);
    expect(full.ids, <String>['a', 'b'], reason: 'not again and again within one process');
    await full.close();

    final _Run next = await open(codec());
    await work(next);
    expect(next.received.map((Envelope e) => (e.id, e.isKept, e.isRetry)), <(String, bool, bool)>[('b', true, true)]);
    expect(count('cp_inbound_parked'), 0);
    await next.close();
  });

  test('a disk that is full for many starts costs nothing: the text comes once there is room', () async {
    int written = 0;
    Future<void> write(QuarantinedInboundEvent _) async => written++;
    final _Run first = await open(codec(), confirms: false, beforeQuarantine: write);
    await receive(first, <String>['a', 'b']);
    await work(first);
    expect(await first.pipe.retryKept('b', 'disk full'), isTrue);
    await first.pipe.confirmCommitted('a');
    expect(first.holes, hasLength(1));
    await first.close();

    for (int i = 0; i < 8; i++) {
      final _Run run = await open(codec(), confirms: false, beforeQuarantine: write);
      await work(run);
      expect(run.ids, <String>['b'], reason: 'start $i');
      expect(await run.pipe.retryKept('b', 'disk full'), isTrue);
      expect(run.holes, isEmpty, reason: 'its hole is there already, and the sender asked');
      await run.close();
    }

    expect(written, 1);

    final _Run free = await open(codec());
    await work(free);
    expect(free.received.map((Envelope e) => (e.id, e.isRetry)), <(String, bool)>[('b', true)]);
    expect(count('cp_inbound_parked'), 0);
    await free.close();
  });

  group('an answer that cannot be written down,', () {
    void fill() => write(
      'CREATE TRIGGER full BEFORE UPDATE ON cp_inbound_parked WHEN NEW.redeliveries = 0 OR NEW.hole_shown = 1 '
      "BEGIN SELECT RAISE(ABORT, 'disk full'); END",
    );
    void free() => write('DROP TRIGGER full');

    /// Four starts have ended without an answer.
    Future<void> fourTries() async {
      await keepAndEnd(<String>['a']);
      write('UPDATE cp_inbound_parked SET redeliveries = 4');
    }

    test('at the last try: the text comes once more when there is room again', () async {
      await fourTries();
      final _Run full = await open(codec(), confirms: false, beforeQuarantine: (_) async => throw StateError('disk full'));
      fill();
      await work(full);
      expect(await full.pipe.retryKept('a', 'disk full'), isTrue);
      await full.close();
      free();
      expect(count('cp_inbound_parked', 'redeliveries = 5 AND hole_shown = 0'), 1);

      final _Run next = await open(codec());
      await work(next);
      expect(next.received.map((Envelope e) => (e.payload['text'], e.isRetry)), <(String, bool)>[('text of a', true)]);
      expect(count('cp_inbound_parked'), 0);
      await next.close();
    });

    test('is written once there is room, without a new start', () async {
      await fourTries();
      final _Run run = await open(codec(), confirms: false);
      fill();
      await work(run);
      expect(await run.pipe.retryKept('a', 'disk full'), isTrue);
      expect(count('cp_inbound_parked', 'redeliveries = 5'), 1);
      free();
      await _until(() => count('cp_inbound_parked', 'redeliveries = 0') == 1);
      expect(count('cp_inbound_parked', 'redeliveries = 0'), 1);
      await run.close();
    });

    for (final (String how, bool isBefore, void Function(InboundPipe) end) in <(String, bool, void Function(InboundPipe))>[
      ('halted', false, (InboundPipe pipe) => pipe.haltForSuspend()),
      ('stopped', false, (InboundPipe pipe) => pipe.stop()),
      ('stopped before the answer', true, (InboundPipe pipe) => pipe.stop()),
    ]) {
      test('is not written while the pipe is $how, and is after the next start', () async {
        await fourTries();
        final _Run run = await open(codec(), confirms: false);
        fill();
        await work(run);
        if (isBefore) end(run.pipe);
        expect(await run.pipe.retryKept('a', 'disk full'), isTrue);
        if (!isBefore) end(run.pipe);
        free();
        await Future<void>.delayed(const Duration(milliseconds: 1500));
        expect(count('cp_inbound_parked', 'redeliveries = 5'), 1);
        await run.pipe.start(processInterval: const Duration(hours: 1));
        await _until(() => count('cp_inbound_parked', 'redeliveries = 0') == 1);
        await run.close();
      });
    }

    test('is forgotten when the store is cleared', () async {
      await fourTries();
      final _Run run = await open(codec(), confirms: false);
      fill();
      await work(run);
      expect(await run.pipe.retryKept('a', 'disk full'), isTrue);
      await wipe(run);
      free();
      await receive(run, <String>['c']);
      await work(run);
      write('UPDATE cp_inbound_parked SET redeliveries = 3');
      await Future<void>.delayed(const Duration(milliseconds: 1500));
      expect(count('cp_inbound_parked', 'redeliveries = 3'), 1);
      await run.close();
    });
  });

  test('a text that ends the process each time is given up after one more start, its hole shown before', () async {
    await keepAndEnd(<String>['a', 'b']);
    final List<int> holes = <int>[];
    final List<bool> had = <bool>[];
    for (int i = 0; i < 7; i++) {
      final _Run run = await open(codec(), confirms: false);
      await work(run);
      had.add(run.ids.contains('a'));
      holes.add(run.holes.length);
      run.store.close();
      ended.add(run);
    }
    expect(had, <bool>[true, true, true, true, true, true, false]);
    expect(holes, <int>[0, 0, 0, 0, 0, 1, 0]);
    expect(count('cp_inbound_parked', "event_id = 'a'"), 0);
  });

  test('a week after it came a text that still cannot be saved is given up, and nothing readable is left of it', () async {
    final _Run first = await open(codec(), confirms: false);
    await receive(first, <String>['a']);
    await work(first);
    await first.close();
    sqlite.sqlite3.open(path)
      ..execute('UPDATE cp_inbound_parked SET parked_at = 1')
      ..dispose();

    // However late the next start is, it is tried once more.
    final _Run late = await open(codec(), confirms: false);
    await work(late);
    expect(late.ids, <String>['a']);
    expect(await late.pipe.retryKept('a', 'disk full'), isTrue);
    expect(late.holes, hasLength(1));
    await late.close();
    expect(count('cp_inbound_parked'), 0);

    final _Run next = await open(codec());
    await work(next);
    expect(next.ids, isEmpty);
    expect(next.holes, isEmpty);
    await next.close();
  });

  test('an answer gives back the tries that ended without one', () async {
    final _Run first = await open(codec(), confirms: false);
    await receive(first, <String>['a']);
    await work(first);
    await first.close();
    for (int i = 0; i < 10; i++) {
      final _Run run = await open(codec(), confirms: false);
      await work(run);
      expect(run.ids, <String>['a'], reason: 'start $i');
      if (i == 3) await run.pipe.retryKept('a', 'disk full');
      await run.close();
    }
    final _Run last = await open(codec(), confirms: false);
    await work(last);
    expect(last.ids, isEmpty, reason: 'then it is given up');
    expect(last.holes, isEmpty, reason: 'its hole is there since the answer');
    await last.close();
  });

  for (final bool isSlow in <bool>[false, true]) {
    test('a text that cannot be saved hides none behind it that ends the process${isSlow ? ', also with more in between' : ''}', () async {
      final _Run first = await open(codec(), confirms: false);
      await receive(first, <String>['a', if (isSlow) 'a2', 'b', 'c']);
      await work(first);
      await first.close();
      for (int i = 0; i < 6; i++) {
        final _Run run = await open(codec(), confirms: false);
        await work(run);
        expect(run.ids, <String>['a', if (isSlow) 'a2', 'b', 'c'], reason: 'start $i');
        await run.pipe.retryKept('a', 'disk full');
        if (isSlow) await run.pipe.retryKept('a2', 'disk full');
        if (i == 5) expect(run.holes.map((QuarantinedInboundEvent e) => e.eventId), contains('b'));
        await run.close(); // While it is at "b".
      }
      final _Run next = await open(codec(), confirms: false);
      await work(next);
      expect(next.ids, <String>['a', if (isSlow) 'a2', 'c']);
      expect(next.holes, isEmpty, reason: 'it was shown before the last try');
      expect((await next.store.getParkedInboundById('c'))!.redeliveries, 0, reason: 'the host never got to it');
      await next.close();
    });
  }

  test('one whose hole cannot be written down either is tried again, and its hole shown when it can', () async {
    bool canWrite = false;
    Future<void> beforeQuarantine(QuarantinedInboundEvent _) async {
      if (!canWrite) throw StateError('disk full');
    }

    final _Run full = await open(codec(), confirms: false, beforeQuarantine: beforeQuarantine);
    await receive(full, <String>['a']);
    await work(full);
    expect(await full.pipe.retryKept('a', 'disk full'), isTrue);
    expect(full.holes, isEmpty);
    await full.close();
    // Not even after the week is it given up without a hole.
    sqlite.sqlite3.open(path)
      ..execute('UPDATE cp_inbound_parked SET parked_at = 1')
      ..dispose();
    final _Run stillFull = await open(codec(), confirms: false, beforeQuarantine: beforeQuarantine);
    await work(stillFull);
    expect(await stillFull.pipe.retryKept('a', 'disk full'), isTrue);
    await stillFull.close();

    canWrite = true;
    final _Run next = await open(codec(), confirms: false, beforeQuarantine: beforeQuarantine);
    await work(next);
    expect(await next.pipe.retryKept('a', 'disk full'), isTrue);
    expect(next.holes, hasLength(1));
    await next.close();
  });

  test('one that turns out later never to be savable is gone, its hole shown once', () async {
    final _Run run = await open(codec(), confirms: false);
    await receive(run, <String>['a']);
    await work(run);
    await run.pipe.retryKept('a', 'disk full');
    await run.pipe.confirmFailed('a', 'malformed');
    expect(run.holes, hasLength(1));
    expect(count('cp_inbound_parked'), 0);
    await run.close();
  });

  for (final bool isMarked in <bool>[false, true]) {
    test('one that is not kept and whose hole cannot be written down is told all the same (marker of the saved ones: $isMarked)', () async {
      bool canWrite = false;
      final _Run run = await open(
        codec(),
        confirms: false,
        mayKeep: null,
        wasContentCommitted: isMarked ? (String _) async => false : null,
        beforeQuarantine: (QuarantinedInboundEvent _) async {
          if (!canWrite) throw StateError('disk full');
        },
      );
      await receive(run, <String>['a']);
      await work(run);
      await run.pipe.confirmFailed('a', 'disk full');
      // With the marker the same text, opened again, is known as one that was never saved: it is told when it can be written down.
      expect(run.holes, hasLength(isMarked ? 0 : 1));
      canWrite = true;
      write('UPDATE cp_inbound_events SET next_attempt_at = NULL');
      await work(run);
      expect(run.holes.map((QuarantinedInboundEvent e) => (e.eventId, e.cleartextChatId)), <(String, String)>[('a', 'chat')]);
      expect(count('cp_inbound_events', "status = 'FAILED'"), 1);
      await run.close();
    });
  }

  for (final bool isShutDown in <bool>[false, true]) {
    test('one that is not kept is told also when its row cannot be put aside${isShutDown ? ', but not after a shutdown' : ''}', () async {
      final _Run run = await open(codec(), confirms: false, mayKeep: null);
      await receive(run, <String>['a']);
      await work(run);
      write("CREATE TRIGGER full BEFORE UPDATE ON cp_inbound_events BEGIN SELECT RAISE(ABORT, 'disk full'); END");
      if (isShutDown) await run.pipe.shutdown();
      await run.pipe.confirmFailed('a', 'disk full');
      expect(run.holes, hasLength(isShutDown ? 0 : 1));
      await run.close();
    });
  }

  test('of a text that is not kept there is nothing to try again', () async {
    final _Run run = await open(codec(), confirms: false, mayKeep: null);
    await receive(run, <String>['a']);
    await work(run);
    expect(await run.pipe.retryKept('a', 'disk full'), isFalse);
    expect(run.holes, isEmpty, reason: 'the host reports it as failed');
    await run.close();
  });

  test('more kept texts than one batch come before anything newer', () async {
    final List<String> old = <String>[for (int i = 0; i < 130; i++) 't$i'];
    final _Run first = await open(codec(), confirms: false);
    await receive(first, old);
    await work(first);
    await receive(first, <String>[for (int i = 0; i < 5; i++) 'n$i']);
    first.store.close();
    ended.add(first);

    final _Run next = await open(codec());
    await work(next);
    expect(next.ids, <String>[...old, for (int i = 0; i < 5; i++) 'n$i']);
    await next.close();
  });

  test('ones without a subscriber hold up nothing newer', () async {
    final _Run first = await open(codec(), confirms: false);
    await receive(first, <String>[for (int i = 0; i < 130; i++) 't$i']);
    await work(first);
    // Straight into the store: one that arrives would be handled at once.
    await first.store.storeInbound(
      const InboundEntry(eventId: 'n', eventName: 'direct_message', rawData: '{"text":"n"}', senderAddr: 'peer::dev', timestamp: 2000),
    );
    first.store.close();
    ended.add(first);

    final _Keyed keyed = codec();
    final _Run next = await open(keyed, listens: false);
    await work(next);
    expect(keyed.decoded, <String>['n']);
    await next.close();
  });

  group('a wipe', () {
    late Completer<void> asked;
    late Completer<bool> answer;
    setUp(() {
      asked = Completer<void>();
      answer = Completer<bool>();
    });
    Future<bool> elsewhere(String _) {
      if (!asked.isCompleted) asked.complete();
      return answer.future;
    }

    for (final bool isShutdown in <bool>[false, true]) {
      test(
        '${isShutdown ? '(or a shutdown that does not wait) ' : ''}leaves nothing for the next one to listen, however much was read before it',
        () async {
          await keepAndEnd(<String>[for (int i = 0; i < 20; i++) 't$i']);
          final _Run run = await open(codec(), wasHandledElsewhere: elsewhere);
          await asked.future;
          if (isShutdown) {
            await run.pipe.shutdown(grace: const Duration(milliseconds: 20));
          } else {
            run.pipe.stop();
            await wipe(run);
          }
          answer.complete(false);
          await _settle();
          expect(run.ids + run.acked, isEmpty);
          expect(count('cp_inbound_parked'), isShutdown ? 20 : 0);
          await run.close();
        },
      );
    }

    test('and a single one that goes meanwhile is not handed over either', () async {
      await keepAndEnd(<String>['a', 'b']);
      final _Run run = await open(codec(), wasHandledElsewhere: elsewhere);
      await asked.future;
      // Its chat is deleted.
      await run.pipe.confirmCommitted('a');
      answer.complete(false);
      await work(run);
      expect(run.ids, <String>['b']);
      await run.close();
    });

    for (final bool isKept in <bool>[true, false]) {
      test('takes along what is just being decoded (kept: $isKept)', () async {
        final _Keyed slow = codec(end: _End.afterStore, at: 'a');
        final _Run run = await open(slow, mayKeep: (EventType _, Map<String, dynamic> _, String? _) => isKept);
        await receive(run, <String>['a', 'b']);
        final Future<void> pass = run.pipe.processQueue();
        await slow.reached.future;
        await wipe(run);
        slow.goOn.complete();
        await pass;
        await _settle();
        expect(run.ids + run.acked, isEmpty);
        expect(slow.decoded, <String>['a']);
        await run.close();
      });
    }

    test('takes along what is just coming in', () async {
      final _Run run = await open(codec(), wasHandledElsewhere: elsewhere);
      await receive(run, <String>['a']);
      await asked.future;
      await wipe(run);
      answer.complete(false);
      await _settle();
      await work(run);
      expect((count('cp_inbound_events'), run.ids.length), (0, 0));
      await run.close();
    });

    for (final bool isKept in <bool>[true, false]) {
      test('while the host writes down a hole tells nobody of it (kept: $isKept)', () async {
        final _Run run = await open(
          codec(),
          confirms: false,
          mayKeep: isKept ? _always : null,
          beforeQuarantine: (QuarantinedInboundEvent _) async {
            asked.complete();
            await answer.future;
          },
        );
        await receive(run, <String>['a']);
        await work(run);
        final Future<void> failing = run.pipe.confirmFailed('a', 'malformed');
        await asked.future;
        await wipe(run);
        answer.complete(true);
        await failing;
        expect(run.holes, isEmpty);
        expect((count('cp_inbound_events'), count('cp_inbound_parked')), (0, 0));
        await run.close();
      });
    }
  });

  group('a wipe before the host is asked to write down a hole', () {
    late List<String> written;
    late Completer<void> asked;
    late Completer<void> goOn;
    setUp(() {
      written = <String>[];
      asked = Completer<void>();
      goOn = Completer<void>();
    });
    const String atLastAttempt =
        'CREATE TRIGGER last AFTER INSERT ON cp_inbound_events BEGIN '
        'UPDATE cp_inbound_events SET attempts = 7 WHERE event_id = NEW.event_id; END';

    Future<void> stopHere() {
      if (!asked.isCompleted) asked.complete();
      return goOn.future;
    }

    Future<void> wipeAndGoOn(_Run run) async {
      await asked.future;
      await wipe(run);
      goOn.complete();
      await Future<void>.delayed(const Duration(milliseconds: 60));
      expect(run.holes, isEmpty);
      expect((count('cp_inbound_events'), count('cp_inbound_parked')), (0, 0));
      await run.close();
    }

    test('leaves none: while it is asked what it has saved', () async {
      used.add('a');
      final _Run run = await open(
        codec(),
        wasContentCommitted: (String _) => stopHere().then((_) => false),
        beforeQuarantine: (QuarantinedInboundEvent hole) async => written.add(hole.eventId),
      );
      await receive(run, <String>['a']);
      unawaited(run.pipe.processQueue());
      await wipeAndGoOn(run);
      expect(written + run.acked, isEmpty);
    });

    test('and it is not asked again when that falls into its writing, at the last attempt', () async {
      used.add('a');
      final _Run run = await open(
        codec(),
        wasContentCommitted: (String _) async => false,
        beforeQuarantine: (QuarantinedInboundEvent hole) {
          written.add(hole.eventId);
          return stopHere();
        },
      );
      write(atLastAttempt);
      await receive(run, <String>['a']);
      unawaited(run.pipe.processQueue());
      await wipeAndGoOn(run);
      expect(written, <String>['a']);
      expect(run.acked, isEmpty);
    });

    test('nor when any other error ended the decode', () async {
      final _Keyed slow = codec(end: _End.beforeStore, at: 'a');
      final _Run run = await open(slow, mayKeep: null, beforeQuarantine: (QuarantinedInboundEvent hole) async => written.add(hole.eventId));
      write(atLastAttempt);
      await receive(run, <String>['a']);
      unawaited(run.pipe.processQueue());
      await slow.reached.future;
      await wipe(run);
      slow.goOn.completeError(StateError('?'));
      await _settle();
      expect(written, isEmpty);
      expect(run.holes, isEmpty);
      await run.close();
    });

    test('and it is not even asked whether the text may be kept', () async {
      final _Keyed slow = codec(end: _End.beforeStore, at: 'a');
      final _Run run = await open(
        slow,
        mayKeep: (EventType _, Map<String, dynamic> payload, String? _) {
          written.add('${payload['text']}');
          return true;
        },
      );
      await receive(run, <String>['a']);
      unawaited(run.pipe.processQueue());
      await slow.reached.future;
      await wipe(run);
      slow.goOn.complete();
      await _settle();
      expect(written + run.ids + run.acked, isEmpty);
      await run.close();
    });

    test('nor for a kept one, while the time is read', () async {
      final _LateClock clock = _LateClock();
      final _Run run = await open(
        codec(),
        confirms: false,
        clock: clock,
        beforeQuarantine: (QuarantinedInboundEvent hole) async => written.add(hole.eventId),
      );
      await receive(run, <String>['a']);
      await work(run);
      clock.wait = stopHere;
      unawaited(run.pipe.retryKept('a', 'disk full'));
      await wipeAndGoOn(run);
      expect(written, isEmpty);
    });
  });

  for (final bool mayKeep in <bool>[true, false]) {
    test('a wipe by another connection is noticed by the row that is gone (kept: $mayKeep)', () async {
      final Completer<bool> answer = Completer<bool>();
      final Completer<void> isAsked = Completer<void>();
      final _Run run = await open(
        codec(),
        processInterval: const Duration(milliseconds: 200),
        mayKeep: (EventType _, Map<String, dynamic> _, String? _) {
          if (isAsked.isCompleted) return true;
          isAsked.complete();
          return answer.future;
        },
      );
      // After the pass of the start, so one tick takes all three.
      await Future<void>.delayed(const Duration(milliseconds: 500));
      await receive(run, <String>['a', 'b', 'c']);
      await isAsked.future;
      write("DELETE FROM cp_inbound_events WHERE event_id = 'a'");
      answer.complete(mayKeep);
      await _until(() => run.ids.length == 2, within: const Duration(seconds: 3));
      expect(run.ids, <String>['b', 'c'], reason: 'the others are not held up until the next forced pass');
      expect(run.acked, isNot(contains('a')));
      expect(used, <String>{'b', 'c'});
      await run.close();
    });
  }

  test('a wipe by another connection after a text was stored: it is not handed over, nor confirmed to the server', () async {
    final _Keyed keyed = codec(end: _End.afterStore, at: 'a');
    final _Run run = await open(keyed);
    await receive(run, <String>['a']);
    final Future<int> pass = run.pipe.processQueue();
    await keyed.reached.future;
    final EventStoreSqlite other = await EventStoreSqlite.open(dbPath: path, clock: SystemClock(), registry: kTestEventTypeRegistry);
    await other.clear();
    other.close();
    keyed.goOn.complete();
    await pass;
    await _settle();
    expect(run.received, isEmpty);
    expect(run.acked, isEmpty);
    expect(run.holes, isEmpty);
    await run.close();
  });

  for (final bool isWritten in <bool>[false, true]) {
    test('a wipe by another connection at the last try, while the host ${isWritten ? 'writes down the hole' : 'looks what it has saved'}: '
        'the text is not handed over, nor confirmed to the server', () async {
      await keepAndEnd(<String>['a']);
      write('UPDATE cp_inbound_parked SET redeliveries = 5');
      final Completer<void> isAsked = Completer<void>();
      final Completer<void> goOn = Completer<void>();
      Future<void> wait() {
        isAsked.complete();
        return goOn.future;
      }

      final _Run run = await open(
        codec(),
        wasContentCommitted: (String _) => isWritten ? Future<bool>.value(false) : wait().then((_) => false),
        beforeQuarantine: (QuarantinedInboundEvent _) async => isWritten ? wait() : null,
      );
      await isAsked.future;
      final EventStoreSqlite other = await EventStoreSqlite.open(dbPath: path, clock: SystemClock(), registry: kTestEventTypeRegistry);
      await other.clear();
      other.close();
      goOn.complete();
      await _settle();
      await work(run);
      expect(run.received, isEmpty);
      expect(run.acked, isEmpty);
      expect(run.holes, isEmpty);
      await run.close();
    });
  }

  group('whether another process has cleared the store cannot be read for a moment: the text comes a pass later,', () {
    const Duration tick = Duration(milliseconds: 200);
    void damage(String id) => write("UPDATE cp_inbound_parked SET parked_at = 'x' WHERE event_id = '$id'");
    void repair() => write('UPDATE cp_inbound_parked SET parked_at = 1');

    test('once it was stored', () async {
      final _Keyed keyed = codec(end: _End.afterStore, at: 'a');
      final _Run run = await open(keyed, processInterval: tick);
      await receive(run, <String>['a', 'b']);
      await keyed.reached.future;
      damage('a');
      keyed.goOn.complete();
      await _until(() => run.log.any((String line) => line.contains('cannot be looked up')));
      expect(run.ids + run.acked, isEmpty);
      repair();
      await _until(() => run.ids.length == 2, within: const Duration(seconds: 3));
      expect(run.ids, <String>['a', 'b']);
      await _until(() => run.acked.length == 2);
      await run.close();
    });

    test('at its last try, with nothing before it, its hole shown once, and as if no look had failed', () async {
      await keepAndEnd(<String>['a', 'b']);
      write("UPDATE cp_inbound_parked SET redeliveries = 5 WHERE event_id = 'a'");
      damage('a');
      final _Run run = await open(codec(), beforeQuarantine: (QuarantinedInboundEvent _) async => damage('a'));
      int failed() => run.log.where((String line) => line.contains('left for later')).length;
      // Three in a row would give it up. Two fail, the first at the start.
      await _until(() => failed() == 1);
      await work(run);
      // Then the one after the hole.
      repair();
      await work(run);
      // And two more.
      await work(run);
      await work(run);
      expect(failed(), 5);
      expect(run.ids + run.acked, isEmpty);
      repair();
      await work(run);
      expect(run.ids, <String>['a', 'b']);
      expect(run.holes, hasLength(1));
      await run.close();
    });
  });

  test('an id is not noted, nor confirmed to the server, for a store that is cleared meanwhile', () async {
    await keepAndEnd(<String>['a']);
    final Completer<void> goOn = Completer<void>();
    final Completer<void> isAsked = Completer<void>();
    final _LateClock clock = _LateClock();
    final _Run run = await open(
      codec(),
      storeClock: clock,
      wasHandledElsewhere: (String _) async {
        clock.wait = () {
          if (!isAsked.isCompleted) isAsked.complete();
          return goOn.future;
        };
        return true;
      },
    );
    await isAsked.future;
    await wipe(run);
    goOn.complete();
    await _settle();
    expect(count('cp_processed_events'), 0);
    expect(run.acked, isEmpty);
    await run.close();
  });

  test(
    'the other process has the decode lease for a while: it is asked for once a tick, and what waits comes as soon as it is free',
    () async {
      int refused = 0;
      bool isFree = false;
      final _Run run = await open(
        codec(),
        processInterval: const Duration(milliseconds: 100),
        acquireDecodeLease: () async {
          if (isFree) return () {};
          refused++;
          return null;
        },
      );
      await receive(run, <String>['a']);
      await Future<void>.delayed(const Duration(milliseconds: 1000));
      expect(refused, inInclusiveRange(3, 12));
      isFree = true;
      // Shorter than the forced pass takes to come.
      await _until(() => run.ids.isNotEmpty, within: const Duration(milliseconds: 1000));
      await run.close();
    },
  );

  test('one that cannot be read for a moment comes later in the same process', () async {
    await keepAndEnd(<String>['a', 'b']);
    bool hasFailed = false;
    final _Run run = await open(
      codec(),
      processInterval: const Duration(milliseconds: 100),
      wasHandledElsewhere: (String id) async {
        if (id == 'a' && !hasFailed) {
          hasFailed = true;
          write('ALTER TABLE cp_inbound_parked RENAME TO gone');
        }
        return false;
      },
    );
    await _until(() => hasFailed);
    write('ALTER TABLE gone RENAME TO cp_inbound_parked');
    await _until(() => run.ids.length == 2);
    expect(run.ids, <String>['a', 'b']);
    await run.close();
  });

  test('one that can never be read holds up the others for a moment only, and is given up after some starts with its hole', () async {
    await keepAndEnd(<String>['a', 'b', 'c']);
    // Not a number, so the entry cannot be read.
    write("UPDATE cp_inbound_parked SET parked_at = 'x' WHERE event_id = 'b'");
    final List<String> holes = <String>[];
    for (int i = 0; i < 6; i++) {
      final _Run run = await open(codec(), confirms: false, processInterval: const Duration(milliseconds: 10));
      run.transport.emit(raw('n$i', 10 + i));
      await _until(() => run.ids.contains('n$i'));
      expect(run.ids.where((String id) => !id.startsWith('n')), <String>['a', 'c'], reason: 'start $i');
      expect(run.log.where((String line) => line.contains('left for later')), hasLength(lessThanOrEqualTo(3)), reason: 'start $i');
      for (final String id in run.ids.toList()) {
        if (id.startsWith('n')) await run.pipe.confirmCommitted(id);
        if (id == 'a' || id == 'c') expect(await run.pipe.retryKept(id, 'disk full'), isTrue);
      }
      await _settle();
      holes.addAll(run.holes.map((QuarantinedInboundEvent e) => e.eventId));
      await run.close();
    }
    expect(holes.where((String id) => id == 'b'), hasLength(1));
    expect(count('cp_inbound_parked', "event_id = 'b'"), 0);
    expect(count('cp_inbound_parked'), 2);
  });

  test('a table that cannot be read at all holds up what is new for a moment only', () async {
    await keepAndEnd(<String>['a']);
    final _Run run = await open(codec(), listens: false, processInterval: const Duration(milliseconds: 10));
    write('ALTER TABLE cp_inbound_parked RENAME COLUMN timestamp TO gone');
    run.listen(confirms: false);
    run.transport.emit(raw('n'));
    await _until(() => run.ids.contains('n'));
    expect(run.ids, <String>['n']);
    write('ALTER TABLE cp_inbound_parked RENAME COLUMN gone TO timestamp');
    await _until(() => run.ids.contains('a'));
    await run.close();
  });

  group('a second copy of a text that is kept', () {
    for (final bool isKeyStoreFull in <bool>[false, true]) {
      test('is not taken in, however late it is written (its key ${isKeyStoreFull ? 'not ' : ''}settled)', () async {
        final _Run run = await open(codec(isKeyStoreFull: isKeyStoreFull), confirms: false, wasContentCommitted: (String _) async => false);
        await receive(run, <String>['a']);
        await work(run);
        // Looked for before the first one was stored, written only now.
        await run.store.storeInbound(
          const InboundEntry(
            eventId: 'a',
            eventName: 'direct_message',
            rawData: '{"text":"text of a"}',
            senderAddr: 'peer::dev',
            timestamp: 1,
          ),
        );
        expect(count('cp_inbound_events'), 0);
        await work(run);
        expect(run.ids, <String>['a']);
        expect(run.holes, isEmpty);
        await run.close();
      });
    }

    const String staged =
        "INSERT INTO cp_inbound_events (event_id, event_name, raw_data, sender_registration_id, timestamp, status) "
        "VALUES ('a', 'direct_message', '{\"text\":\"text of a\"}', 'peer::dev', 1000, 'PENDING')";

    test('is not decoded when another process has staged it', () async {
      await keepAndEnd(<String>['a']);
      write(staged);
      final _Keyed keyed = codec();
      final _Run next = await open(keyed, confirms: false, wasContentCommitted: (String _) async => false);
      await work(next);
      expect(next.ids, <String>['a']);
      expect(next.holes, isEmpty);
      expect(keyed.decoded, isEmpty);
      expect(count('cp_inbound_events'), 0);
      await next.close();
    });

    for (final (String how, Future<void> Function(_Run) settle) in <(String, Future<void> Function(_Run))>[
      ('confirmed', (_Run run) => run.pipe.confirmCommitted('a')),
      ('confirmed and checked', (_Run run) => run.pipe.confirmCommittedChecked('a')),
      ('given up', (_Run run) => run.pipe.confirmFailed('a', 'malformed')),
    ]) {
      test('goes with it when that is $how', () async {
        final _Run run = await open(codec(isKeyStoreFull: true), confirms: false);
        await receive(run, <String>['a']);
        await work(run);
        write(staged);
        await settle(run);
        expect((count('cp_inbound_events'), count('cp_inbound_parked')), (0, 0));
        await work(run);
        expect(run.ids, <String>['a']);
        await run.close();
      });
    }

    test('is not claimed either, when it comes in the middle of a pass', () async {
      final _Run run = await open(codec(), confirms: false);
      await receive(run, <String>['a']);
      await work(run);
      write(staged);
      expect(await run.store.markProcessing('a'), isFalse);
      await run.close();
    });
  });

  test('one saved after more than a week is settled by the checked confirmation too', () async {
    await keepAndEnd(<String>['a', 'b']);
    const int back = 8 * 24 * 3600 * 1000;
    write('UPDATE cp_processed_events SET recorded_at = recorded_at - $back');
    write('UPDATE cp_inbound_parked SET parked_at = parked_at - $back');
    final _Run next = await open(codec(), confirms: false);
    await receive(next, <String>['a', 'b']);
    await work(next);
    expect(next.ids, <String>['a', 'b']);
    expect(count('cp_inbound_events'), 0, reason: 'a copy the server sends now is dropped');
    for (final String id in next.ids) {
      expect(await next.pipe.confirmCommittedChecked(id), InboundQueueSettlementResult.alreadySettled);
    }
    expect(count('cp_inbound_parked'), 0);
    expect(count('cp_processed_events'), 2);
    await next.close();
  });

  test('the last try is given back too when only its hole cannot be marked', () async {
    await keepAndEnd(<String>['a']);
    write('UPDATE cp_inbound_parked SET redeliveries = 4');
    write("CREATE TRIGGER full BEFORE UPDATE OF hole_shown ON cp_inbound_parked BEGIN SELECT RAISE(ABORT, 'disk full'); END");
    final _Run run = await open(codec(), confirms: false);
    await work(run);
    expect(count('cp_inbound_parked', 'redeliveries = 5'), 1);
    expect(await run.pipe.retryKept('a', 'disk full'), isTrue);
    await run.close();
    write('DROP TRIGGER full');
    final _Run next = await open(codec());
    await work(next);
    expect(next.ids, <String>['a']);
    await next.close();
  });

  test('one that is given back while it is settled, or a pass runs, neither comes back nor comes twice', () async {
    final _LateClock clock = _LateClock();
    final _Run run = await open(codec(), confirms: false, storeClock: clock);
    await receive(run, <String>['a', 'b']);
    await work(run);
    final Completer<void> goOn = Completer<void>();
    clock.wait = () => goOn.future;
    final Future<int> givingBack = run.pipe.parkDecoded(List<Envelope>.of(run.received));
    run.pipe.subscribe(EventChannel.message);
    await run.pipe.processQueue();
    await _settle();
    expect(run.ids, <String>['a', 'b']);
    await run.store.markCommitted('a');
    clock.wait = null;
    goOn.complete();
    expect(await givingBack, 1);
    await work(run);
    expect(run.ids, <String>['a', 'b', 'b']);
    expect(count('cp_inbound_parked'), 1);
    await run.close();
  });

  test('one the host saved before the process ended is no hole, however often it was handed over', () async {
    await keepAndEnd(<String>['a', 'b']);
    write('UPDATE cp_inbound_parked SET redeliveries = 5');
    final List<String> persisted = <String>[];
    final _Run next = await open(
      codec(),
      wasContentCommitted: (String id) async => id == 'a',
      beforeQuarantine: (QuarantinedInboundEvent hole) async => persisted.add(hole.eventId),
    );
    await work(next);
    expect(persisted, <String>['b']);
    expect(next.holes.single.eventId, 'b');
    expect(count('cp_inbound_parked'), 0);
    await next.close();
  });

  test('one that is given back at every stop is never given up', () async {
    await keepAndEnd(<String>['a']);
    for (int i = 0; i < 8; i++) {
      final _Run run = await open(codec(), confirms: false);
      await work(run);
      expect(run.ids, <String>['a'], reason: 'session $i');
      await run.pipe.parkDecoded(run.received);
      await run.close();
    }
  });

  test('everything that comes again says so', () async {
    await keepAndEnd(<String>['a', 'b']);
    for (int i = 0; i < 2; i++) {
      final _Run run = await open(codec(), confirms: false);
      await work(run);
      expect(run.received.map((Envelope e) => (e.id, e.isRetry)), <(String, bool)>[('a', true), ('b', true)]);
      await run.close();
    }
  });

  test('a host that fails to take a hole holds up nothing, and it is told once', () async {
    await keepAndEnd(<String>['a', 'b', 'c']);
    write("UPDATE cp_inbound_parked SET redeliveries = 6 WHERE event_id = 'a'");
    final _Run run = await open(codec(), confirms: false, onQuarantined: (QuarantinedInboundEvent _) => throw StateError('host'));
    await receive(run, <String>['d']);
    for (int i = 0; i < 4; i++) {
      await work(run);
    }
    expect(run.ids, <String>['b', 'c', 'd']);
    expect(run.holes, hasLength(1));
    await run.pipe.confirmFailed('b', 'malformed');
    expect(count('cp_inbound_parked', "event_id IN ('a', 'b')"), 0);
    await run.close();
  });

  group('a store that can read and not write', () {
    test('keeps the order: nothing newer comes before what is kept', () async {
      await keepAndEnd(<String>['a', 'b']);
      write("CREATE TRIGGER full BEFORE UPDATE ON cp_inbound_parked BEGIN SELECT RAISE(ABORT, 'disk full'); END");
      final _Run run = await open(codec(), confirms: false);
      await receive(run, <String>['n']);
      await work(run);
      expect(run.ids, <String>['a', 'b', 'n']);
      await run.close();
    });

    test('has a hole shown once, when it can be marked', () async {
      await keepAndEnd(<String>['a', 'b']);
      write("UPDATE cp_inbound_parked SET redeliveries = 5 WHERE event_id = 'b'");
      write("CREATE TRIGGER full BEFORE UPDATE ON cp_inbound_parked BEGIN SELECT RAISE(ABORT, 'disk full'); END");
      final List<String> persisted = <String>[];
      Future<_Run> next() =>
          open(codec(), confirms: false, beforeQuarantine: (QuarantinedInboundEvent hole) async => persisted.add(hole.eventId));
      for (int i = 0; i < 3; i++) {
        final _Run run = await next();
        for (int j = 0; j < 4; j++) {
          await work(run);
          await receive(run, <String>['n$i$j']);
        }
        expect(await run.pipe.retryKept('a', 'disk full'), isTrue);
        expect(run.holes, isEmpty);
        await run.close();
      }
      expect(persisted, hasLength(6), reason: 'the host recognises it by its id');
      write('DROP TRIGGER full');
      final _Run free = await next();
      await work(free);
      expect(await free.pipe.retryKept('a', 'disk full'), isTrue);
      expect(await free.pipe.retryKept('a', 'disk full'), isTrue);
      expect(free.holes.map((QuarantinedInboundEvent e) => e.eventId), <String>['b', 'a']);
      expect(free.received.firstWhere((Envelope e) => e.id == 'a').isRetry, isTrue);
      await free.close();
    });

    test('and one whose parked texts cannot be read hands over nothing newer before them', () async {
      await keepAndEnd(<String>['a']);
      final _Run run = await open(codec(), confirms: false, listens: false);
      await receive(run, <String>['n']);
      write('ALTER TABLE cp_inbound_parked RENAME TO gone');
      run.listen(confirms: false);
      await work(run);
      expect(run.ids, isEmpty);
      write('ALTER TABLE gone RENAME TO cp_inbound_parked');
      await work(run);
      expect(run.ids.first, 'a');
      await run.close();
    });
  });

  for (final bool isSaved in <bool>[true, false]) {
    test('one that is ${isSaved ? 'saved' : 'given up'} while its hole is written down does not come back', () async {
      final Completer<void> goOn = Completer<void>();
      bool isFirst = true;
      final _Run run = await open(
        codec(),
        confirms: false,
        beforeQuarantine: (QuarantinedInboundEvent _) async {
          if (!isFirst) return;
          isFirst = false;
          await goOn.future;
        },
      );
      await receive(run, <String>['a']);
      await work(run);
      final Future<bool> retry = run.pipe.retryKept('a', 'disk full');
      await _settle();
      isSaved ? await run.pipe.confirmCommitted('a') : await run.pipe.confirmFailed('a', 'malformed');
      goOn.complete();
      await retry;
      expect(run.holes, hasLength(isSaved ? 0 : 1));
      expect(count('cp_inbound_parked'), 0);
      await run.close();
    });
  }

  test('one that is older than a week comes all the same when the host listens late: the app was closed', () async {
    await keepAndEnd(<String>['a']);
    write('UPDATE cp_inbound_parked SET parked_at = 1');
    final _Run run = await open(codec(), listens: false);
    await work(run);
    await Future<void>.delayed(const Duration(milliseconds: 40));
    run.listen(confirms: true);
    await work(run);
    expect(run.ids, <String>['a']);
    expect(run.holes, isEmpty);
    await run.close();
  });

  test('one that nobody has listened for in a week stays for half a minute after a start, however often the pipe looks', () async {
    await keepAndEnd(<String>['a']);
    write('UPDATE cp_inbound_parked SET parked_at = 1');
    final _Run run = await open(codec(), listens: false, processInterval: const Duration(milliseconds: 4));
    await Future<void>.delayed(const Duration(milliseconds: 700));
    run.listen(confirms: true);
    await _until(() => run.ids.isNotEmpty);
    expect(run.holes, isEmpty);
    await run.close();
  });

  test('one that nobody has listened for in a week goes with its hole, once the pipe has run for a while', () async {
    final _Run first = await open(codec(), listens: false);
    await receive(first, <String>['a']);
    await work(first);
    await first.close();
    for (final int left in <int>[1, 0]) {
      final _LateClock clock = _LateClock();
      final _Run run = await open(codec(), listens: false, processInterval: const Duration(milliseconds: 4), clock: clock);
      await work(run);
      clock.ahead = const Duration(seconds: 31);
      left == 0 ? await _until(() => run.holes.isNotEmpty) : await Future<void>.delayed(const Duration(milliseconds: 700));
      await _settle();
      expect((count('cp_inbound_parked'), run.holes.length), (left, 1 - left));
      await run.close();
      write('UPDATE cp_inbound_parked SET parked_at = 1');
    }
  });

  test('what the host had before a wipe is not taken back after it, nor its id noted', () async {
    final _Run run = await open(
      codec(),
      confirms: false,
      mayKeep: (EventType _, Map<String, dynamic> payload, String? _) => payload['text'] == 'text of a',
    );
    await receive(run, <String>['a', 'b']);
    await work(run);
    await wipe(run);
    expect(await run.pipe.parkDecoded(List<Envelope>.of(run.received)), 0);
    await run.pipe.confirmCommitted('a');
    expect((count('cp_inbound_parked'), count('cp_processed_events')), (0, 0));
    await work(run);
    expect(run.received, hasLength(2));
    await run.close();
  });

  test('what is given back keeps its order, kept before or not, and comes before what the host never had', () async {
    await keepAndEnd(<String>[for (int i = 0; i < 103; i++) 't$i']);
    final _Run run = await open(
      codec(),
      confirms: false,
      mayKeep: (EventType _, Map<String, dynamic> payload, String? _) => payload['text'] == 'text of k',
    );
    await run.pipe.processQueue();
    await _settle();
    // The first hundred; three were not handed over yet.
    final List<Envelope> had = run.received.take(100).toList();
    await work(run);
    await receive(run, <String>['x', 'y', 'k', 'z']);
    await work(run);
    final Map<String, Envelope> byId = <String, Envelope>{for (final Envelope e in run.received) e.id: e};
    await run.pipe.parkDecoded(<Envelope>[
      ...had,
      for (final String id in <String>['x', 'x', 'y', 'k', 'z']) byId[id]!,
    ]);
    await run.close();
    final _Run next = await open(codec());
    await work(next);
    expect(next.ids, <String>[for (int i = 0; i < 103; i++) 't$i', 'x', 'y', 'k', 'z']);
    await next.close();
  });

  test('retryKept that cannot look says what the pipe knows', () async {
    final _Run run = await open(
      codec(),
      confirms: false,
      mayKeep: (EventType _, Map<String, dynamic> payload, String? _) => payload['text'] == 'text of a',
    );
    await receive(run, <String>['a', 'b']);
    await work(run);
    write('ALTER TABLE cp_inbound_parked RENAME TO gone');
    expect(await run.pipe.retryKept('a', 'disk full'), isTrue);
    expect(await run.pipe.retryKept('b', 'disk full'), isFalse);
    write('ALTER TABLE gone RENAME TO cp_inbound_parked');
    await run.close();
  });

  test('one that somebody listens to the dispatcher for comes too, once the stream is listened to', () async {
    await keepAndEnd(<String>['a']);
    final _Run run = await open(codec(), listens: false, processInterval: const Duration(milliseconds: 4));
    final Stream<Envelope> stream = run.dispatcher.subscribe(EventChannel.message);
    await Future<void>.delayed(const Duration(milliseconds: 300));
    stream.listen(run.received.add);
    // The connection is never quiet for as long as a forced pass takes.
    for (int i = 0; i < 500 && !run.ids.contains('a'); i++) {
      run.transport.emit(raw('n$i', i));
      await Future<void>.delayed(const Duration(milliseconds: 20));
    }
    expect(run.ids.where((String id) => id == 'a'), hasLength(1));
    await run.close();
  });

  test('one that another pipe on the same store gives back comes while this one runs', () async {
    final _Run here = await open(codec(), confirms: false, processInterval: const Duration(milliseconds: 4));
    await _settle();
    final _Run other = await open(codec(), confirms: false);
    await receive(other, <String>['a']);
    await other.pipe.processQueue();
    await _settle();
    await other.pipe.parkDecoded(other.received);
    await other.close();
    await _until(() => here.ids.isNotEmpty);
    expect(here.ids, <String>['a']);
    await here.close();
  });

  test('one the host has taken elsewhere is confirmed to the server, and is no hole at the limit', () async {
    await keepAndEnd(<String>['a', 'b']);
    write("UPDATE cp_inbound_parked SET redeliveries = 5 WHERE event_id = 'b'");
    final _Run next = await open(codec(), wasHandledElsewhere: (String _) async => true);
    await work(next);
    expect(next.ids, isEmpty);
    expect(next.holes, isEmpty);
    // The second one was queued while the first was sent; its turn is the next batch's.
    await next.acks.flush();
    expect(next.acked, <String>['a', 'b']);
    expect(count('cp_inbound_parked'), 0);
    await next.close();
  });

  test('while the host cannot say whether it took them, they wait, and nothing newer goes before them', () async {
    await keepAndEnd(<String>['a', 'b']);
    int refused = 0;
    final _Run run = await open(
      codec(),
      processInterval: const Duration(milliseconds: 100),
      wasHandledElsewhere: (String id) async => id == 'a' && refused < 2 ? throw StateError('locked ${refused++}') : false,
    );
    run.transport.emit(raw('n', 10));
    await _until(() => run.ids.length == 3);
    expect(refused, 2);
    expect(run.ids, <String>['a', 'b', 'n']);
    await run.close();
  });

  ParkedInboundEntry parkedOne(String id, {String name = 'direct_message'}) => ParkedInboundEntry(
    eventId: id,
    eventName: name,
    senderAddr: 'peer::dev',
    timestamp: 1000,
    payload: <String, dynamic>{'text': 'text of $id'},
    awaitsDurableCommit: true,
  );

  List<String> many(String name, int count) => <String>[for (int i = 0; i < count; i++) '$name$i'];

  /// What an earlier start has left: [first], then [nobodys], which nobody listens for, [parked] and, still encrypted, [fresh].
  Future<void> leave({
    List<String> first = const <String>[],
    List<String> nobodys = const <String>[],
    List<String> parked = const <String>[],
    List<String> fresh = const <String>[],
  }) async {
    final EventStoreSqlite before = await EventStoreSqlite.open(dbPath: path, clock: SystemClock(), registry: kTestEventTypeRegistry);
    await before.parkDecodedInbound(<ParkedInboundEntry>[
      for (final String id in first) parkedOne(id),
      for (final String id in nobodys) parkedOne(id, name: 'of_a_later_version'),
      for (final String id in parked) parkedOne(id),
    ]);
    for (final (int i, String id) in fresh.indexed) {
      final RawInboundEvent event = raw(id, i);
      await before.storeInbound(
        InboundEntry(eventId: id, eventName: event.name, rawData: event.data, senderAddr: event.senderAddr, timestamp: event.timestamp),
      );
    }
    before.close();
  }

  group('AM-5356: a pass walks through all that is parked', () {
    for (final (int nobodys, int parked, int fresh, List<int> questions) in <(int, int, int, List<int>)>[
      (0, 1, 100, <int>[1, 99, 1]),
      (0, 101, 5, <int>[100, 1, 5]),
      (150, 30, 90, <int>[100, 80, 70, 20]),
    ]) {
      test('$nobodys nobody listens for, $parked more and $fresh new: one question a page, and a hundred handed over at most', () async {
        final (List<String> u, List<String> p, List<String> n) = (many('u', nobodys), many('p', parked), many('n', fresh));
        await leave(nobodys: u, parked: p, fresh: n);
        final List<List<String>> asked = <List<String>>[];
        int leases = 0;
        final _Run run = await open(
          codec(),
          whichHandledElsewhere: (List<String> ids) async {
            asked.add(ids);
            return const <String>{};
          },
          acquireDecodeLease: () async {
            leases++;
            return () {};
          },
        );
        await _until(() => run.ids.length == parked + fresh);
        expect(run.ids, <String>[...p, ...n]);
        expect(asked.expand((List<String> ids) => ids), <String>[...u, ...p, ...n]);
        expect(asked.map((List<String> ids) => ids.length), questions);
        expect(leases, 2);
        await _until(() => count('cp_inbound_parked') == nobodys);
        await run.close();
      });
    }

    test('a page is taken up whole, however little room is left: the good one before one that cannot be read comes', () async {
      final List<String> f = many('f', 99);
      await leave(first: f, nobodys: many('u', 100), parked: <String>['p', 'bad'], fresh: <String>['n']);
      write("UPDATE cp_inbound_parked SET event_name = x'00' WHERE event_id = 'bad'");
      final List<int> asked = <int>[];
      final _Run run = await open(
        codec(),
        processInterval: const Duration(milliseconds: 10),
        whichHandledElsewhere: (List<String> ids) async {
          asked.add(ids.length);
          return const <String>{};
        },
      );
      await _until(() => run.ids.contains('n'));
      expect(run.ids, <String>[...f, 'p', 'n']);
      expect(asked.take(2), <int>[100, 100]);
      await run.close();
    });

    test('a batch that is full in the middle of a page goes on there with the next one', () async {
      final (List<String> f, List<String> p, List<String> n) = (many('f', 50), many('p', 60), many('n', 5));
      await leave(first: f, nobodys: many('u', 70), parked: p, fresh: n);
      final List<int> asked = <int>[];
      // What had come when each pass began.
      final List<int> before = <int>[];
      _Run? run;
      run = await open(
        codec(),
        processInterval: const Duration(milliseconds: 10),
        acquireDecodeLease: () async {
          if (run == null) return null;
          before.add(run.ids.length);
          return () {};
        },
        whichHandledElsewhere: (List<String> ids) async {
          asked.add(ids.length);
          return const <String>{};
        },
      );
      await _until(() => run!.ids.length == 115);
      expect(run.ids, <String>[...f, ...p, ...n]);
      expect(asked.take(2), <int>[100, 80]);
      expect(before.take(2), <int>[0, 100]);
      await run.close();
    });

    test('while there is no answer for them, nothing newer is asked about', () async {
      await leave(parked: <String>['p'], fresh: <String>['n']);
      final List<List<String>> asked = <List<String>>[];
      final _Run run = await open(
        codec(),
        processInterval: const Duration(milliseconds: 100),
        whichHandledElsewhere: (List<String> ids) async {
          asked.add(ids);
          return asked.length == 1 ? throw StateError('locked') : const <String>{};
        },
      );
      await _until(() => run.ids.length == 2);
      expect(asked, <List<String>>[
        <String>['p'],
        <String>['p'],
        <String>['n'],
      ]);
      await run.close();
    });

    test('a page that cannot be read holds up neither the ones before it nor, for long, what is new', () async {
      final _Run run = await open(codec(), confirms: false);
      await receive(run, <String>['a']);
      await work(run);
      // With `a`, which the host has, these are one page and one more.
      final List<String> p = many('p', 100);
      await run.store.parkDecodedInbound(p.map(parkedOne).toList());
      write("UPDATE cp_inbound_parked SET event_name = x'00' WHERE event_id = 'p99'");
      await run.pipe.start(processInterval: const Duration(milliseconds: 10));
      run.transport.emit(raw('n'));
      await _until(() => run.ids.contains('n'));
      expect(run.ids, <String>['a', ...p.take(99), 'n']);
      write("UPDATE cp_inbound_parked SET event_name = 'direct_message' WHERE event_id = 'p99'");
      await _until(() => run.ids.contains('p99'));
      expect(run.ids, hasLength(102));
      await run.close();
    });

    test('a lease refused every other time does not make it begin the same ones again and again', () async {
      await leave(nobodys: many('u', 100), parked: <String>['p'], fresh: <String>['n']);
      bool isFree = false;
      final _Run run = await open(
        codec(),
        processInterval: const Duration(milliseconds: 10),
        acquireDecodeLease: () async => (isFree = !isFree) ? () {} : null,
      );
      await _until(() => run.ids.length == 2);
      expect(run.ids, <String>['p', 'n']);
      await run.close();
    });

    test('one that is put in front of the others, at any moment of it, makes none come twice', () async {
      final List<String> p = many('p', 120);
      for (int at = 0; at < 30; at++) {
        path = '${dir.path}/at_$at.sqlite';
        // Its key works once, and the key store outlives a run.
        final String a = 'a$at';
        late final _Run run;
        bool isWalk = false;
        // As another pipe on this store gives it back.
        Future<void> putInFront() async {
          for (int i = 0; i < at; i++) {
            await null;
          }
          await run.store.parkDecodedInbound(<ParkedInboundEntry>[parkedOne('x'), parkedOne(a)]);
        }

        run = await open(
          codec(),
          confirms: false,
          // The last thing before the walk.
          acquireDecodeLease: () async {
            if (isWalk) {
              isWalk = false;
              unawaited(putInFront());
              for (int i = 0; i < 10; i++) {
                await null;
              }
            }
            return () {};
          },
        );
        await receive(run, <String>[a]);
        await work(run);
        // With [a], which the host has, these are one page and some more.
        await run.store.parkDecodedInbound(p.map(parkedOne).toList());
        isWalk = true;
        // Whoever begins to listen lets the next pass look for them.
        run.pipe.subscribe(EventChannel.system);
        await work(run);
        run.pipe.subscribe(EventChannel.system);
        await work(run);
        // `x` comes first or last, as it was put in before the walk or behind it.
        expect(run.ids.where((String id) => id != 'x'), <String>[a, ...p], reason: 'put in after $at turns');
        expect(run.ids.where((String id) => id == 'x'), hasLength(1), reason: 'put in after $at turns');
        await run.close();
      }
    });

    for (final int at in <int>[1, 2]) {
      test('who begins to listen during wait $at for the lease gets the parked ones first', () async {
        final List<String> p = many('p', 100);
        await leave(parked: p, fresh: <String>['n']);
        _Run? run;
        int granted = 0;
        run = await open(
          codec(),
          listens: false,
          processInterval: const Duration(milliseconds: 10),
          acquireDecodeLease: () async {
            final _Run? open = run;
            if (open == null) return null;
            if (++granted == at) open.listen(confirms: true);
            return () {};
          },
        );
        await _until(() => run!.ids.length == 101);
        expect(run.ids, <String>[...p, 'n']);
        await run.close();
      });
    }

    test('who begins to listen while the host is asked about a later page gets those of the first page first', () async {
      final List<String> p = many('p', 101);
      await leave(parked: p, fresh: <String>['n']);
      _Run? run;
      int questions = 0;
      run = await open(
        codec(),
        listens: false,
        processInterval: const Duration(milliseconds: 10),
        acquireDecodeLease: () async => run == null ? null : () {},
        whichHandledElsewhere: (List<String> ids) async {
          if (++questions == 2) run!.listen(confirms: true);
          return const <String>{};
        },
      );
      await _until(() => run!.ids.length == 102);
      expect(run.ids, <String>[...p, 'n']);
      await run.close();
    });

    test('who begins to listen while the host is asked about the new ones gets the parked ones first', () async {
      final List<String> p = many('p', 100);
      await leave(parked: p, fresh: <String>['n']);
      _Run? run;
      bool isListening = false;
      run = await open(
        codec(),
        listens: false,
        processInterval: const Duration(milliseconds: 10),
        acquireDecodeLease: () async => run == null ? null : () {},
        whichHandledElsewhere: (List<String> ids) async {
          if (ids.contains('n') && !isListening) {
            isListening = true;
            run!.listen(confirms: true);
          }
          return const <String>{};
        },
      );
      await _until(() => run!.ids.length == 101);
      expect(run.ids, <String>[...p, 'n']);
      await run.close();
    });

    test('what the host gives back during the wait for the lease comes before what is new', () async {
      Future<void> Function()? inTheWait;
      final _Run run = await open(
        codec(),
        confirms: false,
        acquireDecodeLease: () async {
          await inTheWait?.call();
          inTheWait = null;
          return () {};
        },
      );
      await receive(run, <String>['a']);
      await work(run);
      inTheWait = () => run.pipe.parkDecoded(<Envelope>[run.received.last]);
      await receive(run, <String>['n']);
      await work(run);
      expect(run.ids, <String>['a', 'a', 'n']);
      await run.close();
    });

    test('a pipe that was given up during the wait for the lease asks the host nothing any more', () async {
      await leave(parked: <String>['p'], fresh: <String>['n']);
      final Completer<void Function()?> lease = Completer<void Function()?>();
      int questions = 0;
      final _Run run = await open(
        codec(),
        whichHandledElsewhere: (List<String> _) async {
          questions++;
          return const <String>{};
        },
        acquireDecodeLease: () => lease.future,
      );
      unawaited(run.pipe.processQueue());
      await _settle();
      expect(await run.pipe.shutdown(grace: const Duration(milliseconds: 20)), isFalse);
      lease.complete(() {});
      await _settle();
      expect(questions, 0);
      expect(run.received, isEmpty);
      await run.close();
    });
  });

  test('they wait while the push handler has the decode lease, and then ask whether it took them', () async {
    await keepAndEnd(<String>['a', 'b']);
    bool isFree = false;
    int held = 0;
    final Set<String> taken = <String>{};
    final _Run run = await open(
      codec(),
      processInterval: const Duration(milliseconds: 100),
      acquireDecodeLease: () async {
        if (!isFree) return null;
        held++;
        return () => held--;
      },
      wasHandledElsewhere: (String id) async => taken.contains(id),
    );
    await work(run);
    // The first ticks go by.
    await Future<void>.delayed(const Duration(milliseconds: 350));
    expect(run.ids, isEmpty);
    taken.add('a');
    isFree = true;
    // The next tick asks again.
    await _until(() => run.ids.isNotEmpty, within: const Duration(milliseconds: 1500));
    expect(run.ids, <String>['b']);
    expect(held, 0);
    await run.close();
  });

  test('what the other process has decoded meanwhile, and not handed over, comes before what is newer', () async {
    bool isFree = false;
    int asked = 0;
    final _Run run = await open(
      codec(),
      processInterval: const Duration(milliseconds: 100),
      acquireDecodeLease: () async {
        asked++;
        return isFree ? () {} : null;
      },
    );
    await receive(run, <String>['a', 'b']);
    await _until(() => asked > 1);
    final EventStoreSqlite other = await EventStoreSqlite.open(dbPath: path, clock: SystemClock(), registry: kTestEventTypeRegistry);
    await other.parkDecodedInbound(<ParkedInboundEntry>[
      const ParkedInboundEntry(
        eventId: 'a',
        eventName: 'direct_message',
        senderAddr: 'peer::dev',
        timestamp: 1000,
        payload: <String, dynamic>{'text': 'text of a'},
        awaitsDurableCommit: true,
        origin: ParkedInboundOrigin.row,
      ),
    ]);
    other.close();
    isFree = true;
    await _until(() => run.ids.isNotEmpty);
    expect(run.ids.first, 'a');
    await _until(() => run.ids.length == 2);
    await run.close();
  });

  test('a file as the version before leaves it, without the new column and with one it parked itself: each comes', () async {
    await keepAndEnd(<String>['a', 'b']);
    final _Run run = await open(codec(), confirms: false);
    await work(run);
    await run.pipe.retryKept('a', 'disk full');
    await run.close();
    expect(count('cp_inbound_parked', 'redeliveries < 5'), 2, reason: 'it drops what has five');
    // Its own way to park, without the new column.
    write(
      "INSERT INTO cp_inbound_parked (event_id, park_seq, event_name, sender_addr, timestamp, payload_json, awaits_durable_commit, "
      "redeliveries, parked_at, cleartext_chat_id) VALUES ('c', 3, 'direct_message', 'peer::dev', 1, '{}', 1, 0, 1, NULL)",
    );
    write('ALTER TABLE cp_inbound_parked DROP COLUMN hole_shown');
    final _Run next = await open(codec());
    await work(next);
    expect(next.ids, <String>['a', 'b', 'c']);
    await next.close();
  });

  test('a pause leaves nothing readable of saved texts, in the write-ahead file neither', () async {
    final _Run run = await open(Base64WrapperCodec(inner: codec()));
    run.transport.emit(
      RawInboundEvent(
        id: 'a',
        name: 'direct_message',
        data: base64Encode(utf8.encode('{"text":"text of a"}')),
        senderAddr: 'peer::dev',
        timestamp: 1000,
      ),
    );
    await _settle();
    await work(run);
    expect(run.received.single.isKept, isTrue);
    Future<bool> isReadable(String file) async => latin1.decode(await File(file).readAsBytes()).contains('text of a');
    expect(await isReadable('$path-wal'), isTrue);
    // As `CommPipe.quiesceForSuspend` does.
    await run.store.checkpoint();
    expect(await isReadable(path) || await isReadable('$path-wal'), isFalse);
    await run.close();
  });

  test('nor of one that an earlier process kept, once this one has saved it', () async {
    await keepAndEnd(<String>['a']);
    final _Run run = await open(codec(), confirms: false);
    await run.store.checkpoint(truncate: true);
    // Counting it writes its page anew.
    await work(run);
    await run.pipe.confirmCommitted('a');
    expect(latin1.decode(await File('$path-wal').readAsBytes()), contains('text of a'));
    await run.store.checkpoint();
    for (final String file in <String>[path, '$path-wal']) {
      expect(latin1.decode(await File(file).readAsBytes()), isNot(contains('text of a')), reason: file);
    }
    await run.close();
  });

  test('nor what a process that was killed has left there', () async {
    final _Run run = await open(codec());
    await receive(run, <String>['a']);
    await work(run);
    // The files as they are now, not closed.
    await File(path).copy('${dir.path}/killed.sqlite');
    await File('$path-wal').copy('${dir.path}/killed.sqlite-wal');
    await run.close();
    path = '${dir.path}/killed.sqlite';
    expect(latin1.decode(await File('$path-wal').readAsBytes()), contains('text of a'));
    final _Run next = await open(codec());
    await next.store.checkpoint();
    for (final String file in <String>[path, '$path-wal']) {
      expect(latin1.decode(await File(file).readAsBytes()), isNot(contains('text of a')), reason: file);
    }
    await next.close();
  });

  test('a cleared store that somebody else still reads says that the write-ahead file is left', () async {
    final _Run run = await open(codec(), confirms: false);
    await receive(run, <String>['a']);
    await work(run);
    final sqlite.Database reader = sqlite.sqlite3.open(path)
      ..execute('BEGIN')
      ..select('SELECT * FROM cp_inbound_parked');
    await run.store.clear();
    expect(run.log, contains(contains('write-ahead file is not written back')));
    reader.dispose();
    await run.close();
  });

  group('while the host thinks about a text,', () {
    late Completer<bool> answer;
    late Completer<void> isAsked;

    FutureOr<bool> ask(EventType _, Map<String, dynamic> _, String? _) {
      if (!isAsked.isCompleted) isAsked.complete();
      return answer.future;
    }

    setUp(() {
      answer = Completer<bool>();
      isAsked = Completer<void>();
    });

    for (final (String answered, void Function() reply) in <(String, void Function())>[
      ('yes', () => answer.complete(true)),
      ('no', () => answer.complete(false)),
      ('an error', () => answer.completeError(StateError('?'))),
      ('nothing', () {}),
    ]) {
      test('a store that is cleared stays empty, and nothing leaves the pipe ($answered)', () async {
        final _Run run = await open(codec(), mayKeep: ask);
        await receive(run, <String>['a', 'b']);
        unawaited(run.pipe.processQueue());
        await isAsked.future;
        await wipe(run);
        reply();
        await Future<void>.delayed(const Duration(milliseconds: 700));
        expect((count('cp_inbound_parked'), count('cp_inbound_events'), count('cp_processed_events')), (0, 0, 0));
        expect(run.ids + run.acked, isEmpty);
        expect(used, isEmpty);
        await run.close();
      });
    }

    test('a store that is cleared by itself takes nothing back', () async {
      final _Run run = await open(codec(), mayKeep: ask);
      await receive(run, <String>['a']);
      unawaited(run.pipe.processQueue());
      await isAsked.future;
      final Future<int> givenBack = run.store.parkDecodedInbound(const <ParkedInboundEntry>[
        ParkedInboundEntry(
          eventId: 'old',
          eventName: 'direct_message',
          senderAddr: 'peer::dev',
          timestamp: 1,
          payload: <String, dynamic>{},
          awaitsDurableCommit: true,
        ),
      ]);
      await run.store.clear();
      expect(await givenBack, 0);
      expect(count('cp_inbound_parked'), 0);
      answer.complete(false);
      await run.close();
    });

    for (final bool mayKeep in <bool>[true, false]) {
      test('a shutdown that does not wait leaves the text for the next start (the answer: $mayKeep)', () async {
        final _Run run = await open(codec(), mayKeep: ask);
        await receive(run, <String>['a']);
        // A second pass finds the store closed.
        run.pipe.processQueue().ignore();
        await isAsked.future;
        await run.pipe.shutdown(grace: const Duration(milliseconds: 20));
        run.store.close();
        ended.add(run);
        answer.complete(mayKeep);
        await _settle();
        expect(used, isEmpty);

        final _Run next = await open(codec());
        await work(next);
        expect(next.ids, <String>['a']);
        await next.close();
      });
    }

    test('the pipe waits half a second and no longer: the text comes, and is not kept', () async {
      final _Run run = await open(codec(), mayKeep: ask, confirms: false);
      await receive(run, <String>['a']);
      final Stopwatch watch = Stopwatch()..start();
      await run.pipe.processQueue();
      expect(watch.elapsedMilliseconds, inInclusiveRange(450, 2500));
      await _settle();
      expect(run.received.single.isKept, isFalse);
      answer.complete(true);
      await _settle();
      expect(count('cp_inbound_parked'), 0, reason: 'a late yes is none');
      await run.close();
    });

    test('it does so outside the transaction of the key store', () async {
      Object? seen = 'not asked';
      final _Run run = await open(
        codec(),
        mayKeep: (EventType _, Map<String, dynamic> _, String? _) {
          seen = Zone.current[#transaction];
          return true;
        },
      );
      await receive(run, <String>['a']);
      await work(run);
      expect(seen, isNull);
      expect(run.received.single.isKept, isTrue);
      await run.close();
    });
  });

  test('a cleared store leaves nothing readable, in the write-ahead file neither', () async {
    final _Run run = await open(codec(), confirms: false);
    await receive(run, <String>['a']);
    await work(run);
    await run.store.clear();
    for (final String file in <String>[path, '$path-wal']) {
      expect(latin1.decode(await File(file).readAsBytes()), isNot(contains('text of a')), reason: file);
    }
    await run.close();
  });

  test('however many wait, taking in one more reads none of them, in a new file and in one of the version before', () {
    for (final bool isOld in <bool>[false, true]) {
      final sqlite.Database db = sqlite.sqlite3.open(path);
      EventStoreSqliteSchema.ensureInitialized(db);
      if (isOld) {
        db.execute('DROP INDEX idx_cp_inbound_parked_order');
        EventStoreSqliteSchema.ensureInitialized(db);
      }
      for (final String query in <String>[
        'SELECT MAX(park_seq) FROM cp_inbound_parked',
        'SELECT * FROM cp_inbound_parked WHERE park_seq > 1 ORDER BY park_seq LIMIT 100',
      ]) {
        final Iterable<Object?> plan = db.select('EXPLAIN QUERY PLAN $query').map((sqlite.Row row) => row['detail']);
        expect(plan.single, contains('idx_cp_inbound_parked_order'), reason: query);
      }
      db.dispose();
    }
  });

  test('the store overwrites what it deletes, whatever the SQLite library does by itself', () {
    final sqlite.Database db = sqlite.sqlite3.open(path)..execute('PRAGMA secure_delete = OFF');
    EventStoreSqliteSchema.ensureInitialized(db);
    expect(db.select('PRAGMA secure_delete').single.columnAt(0), 1);
    db.dispose();
  });

  test('a saved text leaves nothing readable in the store once it is written back', () async {
    final _Run run = await open(codec());
    await receive(run, <String>['a', 'b']);
    await work(run);
    await run.store.checkpoint(truncate: true);
    final String file = latin1.decode(await File(path).readAsBytes());
    expect(file, isNot(contains('text of a')));
    expect(file, isNot(contains('text of b')));
    expect(await File('$path-wal').length(), 0);
    await run.close();
  });
}

bool _always(EventType type, Map<String, dynamic> payload, String? sender) => true;

Future<void> _settle() => Future<void>.delayed(const Duration(milliseconds: 20));

/// Waits for what a tick of the pipe brings, however long this system takes over a tick. Where a forced pass would bring it as well,
/// [within] is shorter than thirty ticks.
Future<void> _until(bool Function() isThere, {Duration within = const Duration(seconds: 10)}) async {
  for (final Stopwatch watch = Stopwatch()..start(); !isThere();) {
    if (watch.elapsed >= within) fail('it did not come within $within');
    await _settle();
  }
}

/// Where a run is ended.
enum _End { never, beforeStore, afterStore, afterSettle }

class _Run {
  _Run(this.store, this.transport, this.outbound, this.log);

  final List<String> log;

  final EventStoreSqlite store;
  final MockInboundTransport transport;
  final MockOutboundTransport outbound;
  late final InboundPipe pipe;
  late final OutboundPipe acks;
  final Dispatcher dispatcher = Dispatcher();
  final List<Envelope> received = <Envelope>[];
  final List<QuarantinedInboundEvent> holes = <QuarantinedInboundEvent>[];

  /// The events confirmed to the server.
  List<String> get acked => <String>[
    for (final OutboundEnvelope e in outbound.sentBatches.expand((List<OutboundEnvelope> batch) => batch))
      if (e.type == EventType.commPipeAck.wireValue)
        ...((jsonDecode(e.encodedPayload) as Map<String, dynamic>)['acknowledgedEventUuids'] as List<dynamic>).cast<String>(),
  ];

  List<String> get ids => <String>[for (final Envelope e in received) e.id];

  void listen({required bool confirms}) => pipe.subscribe(EventChannel.message).listen((Envelope envelope) {
    received.add(envelope);
    if (confirms && envelope.awaitsDurableCommit) unawaited(pipe.confirmCommitted(envelope.id));
  });

  Future<void> close() async {
    pipe.stop();
    pipe.dispose();
    transport.dispose();
    await _settle();
    store.close();
  }
}

/// Decodes each payload with a key of its own, which works once: [used] outlives a run, as a key store does.
class _Keyed implements StoringEventCodec {
  _Keyed(this.used, {required this.end, required this.at, required this.isKeyStoreFull});

  final Set<String> used;
  final _End end;
  final String at;
  final bool isKeyStoreFull;
  final Completer<void> reached = Completer<void>();
  final Completer<void> goOn = Completer<void>();
  final List<String> decoded = <String>[];

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => jsonEncode(payload);

  @override
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required EventType type, String? encryptionType}) =>
      decodeStoring(encodedPayload, senderId: senderId, type: type, store: (_) async {});

  @override
  Future<Map<String, dynamic>> decodeStoring(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    required Future<void> Function(Map<String, dynamic> payload) store,
    String? encryptionType,
  }) async {
    final Map<String, dynamic> payload = jsonDecode(encodedPayload) as Map<String, dynamic>;
    final String id = (payload['text'] as String).split(' ').last;
    if (used.contains(id)) {
      throw const CodecDecryptFailure(retryClass: InboundRetryClass.duplicate, reason: 'key already used');
    }
    decoded.add(id);
    Future<void> endHere(_End here) async {
      if (id != at || end != here) return;
      reached.complete();
      await goOn.future;
    }

    await endHere(_End.beforeStore);
    // As the key store does: its transaction is a zone.
    await runZoned(() => store(payload), zoneValues: <Object, Object>{#transaction: true});
    await endHere(_End.afterStore);
    if (isKeyStoreFull) throw const CodecDecryptFailure(retryClass: InboundRetryClass.retryable, reason: 'disk full');
    used.add(id);
    await endHere(_End.afterSettle);
    return payload;
  }
}

class _Plain implements EventCodec {
  const _Plain();

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => jsonEncode(payload);

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => jsonDecode(encodedPayload) as Map<String, dynamic>;
}

class _LateClock implements Clock {
  Future<void> Function()? wait;
  Duration ahead = Duration.zero;

  @override
  Future<DateTime> now() async {
    await wait?.call();
    return DateTime.now().add(ahead);
  }
}
