import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:comm_pipe/src/store/impl/file_sync.dart' show syncFileForTest;
import 'package:fake_async/fake_async.dart';
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-5356 — the host is asked what it already took when a pass takes events up, not while they are stored: with a long queue at a
/// start, every question of the host's own screens waited behind one for each copy.
void main() {
  // They end a store in the middle of things and delete its folder at once.
  setUpAll(() => syncFileForTest = (_) async {});
  tearDownAll(() => syncFileForTest = null);

  late Directory dir;
  setUp(() async => dir = await Directory.systemTemp.createTemp('comm_pipe_taken_'));
  tearDown(() => dir.delete(recursive: true));

  Future<EventStoreSqlite> open(String account) async {
    final EventStoreSqlite store = await EventStoreSqlite.open(
      dbPath: '${dir.path}/$account.sqlite',
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
    );
    // Before the folder goes: Windows deletes no file that is still open.
    addTearDown(store.close);
    return store;
  }

  int rows(String account) {
    final sqlite.Database db = sqlite.sqlite3.open('${dir.path}/$account.sqlite');
    final int count = db.select('SELECT COUNT(*) AS n FROM cp_inbound_events').first['n'] as int;
    db.dispose();
    return count;
  }

  for (final bool isBatch in <bool>[true, false]) {
    group(isBatch ? 'asked for a whole batch:' : 'asked one by one:', () {
      test('what the host took is stored as it came and goes with the next pass, confirmed once and not decoded', () async {
        final EventStoreSqlite store = await open('a');
        fakeAsync((FakeAsync async) {
          final _Session it = _Session(store, isBatch: isBatch)
            ..host.taken.add('t')
            ..isLeaseFree = false;
          it.start(async);
          it.socket.emit(_text('t', 1));
          async.elapse(const Duration(seconds: 2));
          expect((rows('a'), it.host.questions), (1, 0));
          expect(it.socket.acceptedEvents.single.id, 't');
          expect(it.acked, isEmpty);
          it.isLeaseFree = true;
          async.elapse(const Duration(seconds: 2));
          expect((rows('a'), it.host.questions), (0, 1));
          expect(it.acked, <String>['t']);
          it.socket.emit(_text('t', 1));
          async.elapse(const Duration(seconds: 2));
          expect((it.host.questions, it.acked.length), (1, 1), reason: 'a later copy is known by its id');
          expect(it.decoded + it.shown, isEmpty);
          it.end(async);
        });
      });

      test('one it takes between the storing and the pass is not decoded either', () async {
        final EventStoreSqlite store = await open('a');
        fakeAsync((FakeAsync async) {
          final _Session it = _Session(store, isBatch: isBatch)..isLeaseFree = false;
          it.start(async);
          it.socket
            ..emit(_text('t', 1))
            ..emit(_text('u', 2));
          async.elapse(const Duration(seconds: 1));
          it.host.taken.add('t');
          it.isLeaseFree = true;
          async.elapse(const Duration(seconds: 2));
          expect(it.decoded, <String>['u']);
          expect(it.shown, <String>['u']);
          expect(it.acked..sort(), <String>['t', 'u']);
          it.end(async);
        });
      });

      for (final bool isTaken in <bool>[true, false]) {
        for (final bool isLiveFirst in <bool>[true, false]) {
          test('two copies at once, the ${isLiveFirst ? 'live' : 'fetched'} one first (taken: $isTaken), count as one', () async {
            final EventStoreSqlite store = await open('a');
            fakeAsync((FakeAsync async) {
              final _Session it = _Session(store, isBatch: isBatch);
              if (isTaken) it.host.taken.add('t');
              it.start(async);
              final List<void Function()> copies = <void Function()>[
                () => it.socket.emit(_text('t', 1)),
                () => it.server.bring(<RawInboundEvent>[_text('t', 1)]),
              ];
              for (final void Function() copy in isLiveFirst ? copies : copies.reversed) {
                copy();
              }
              async.elapse(const Duration(seconds: 3));
              expect(it.decoded, isTaken ? isEmpty : <String>['t']);
              expect(it.shown, it.decoded);
              expect(it.acked, <String>['t']);
              expect(rows('a'), 0);
              it.end(async);
            });
          });
        }
      }

      for (final bool isSilent in <bool>[true, false]) {
        test('without an answer (${isSilent ? 'none comes' : 'an error'}) nothing is guessed, and the next tick asks again', () async {
          final EventStoreSqlite store = await open('a');
          fakeAsync((FakeAsync async) {
            final _Session it = _Session(store, isBatch: isBatch)
              ..host.taken.add('t')
              ..host.isSilent = isSilent
              ..host.unanswered = 2;
            it.start(async);
            it.socket
              ..emit(_text('t', 1))
              ..emit(_text('u', 2));
            for (int turn = 0; it.host.unanswered > 0; turn++) {
              expect(turn, lessThan(200), reason: 'it is asked twice');
              async.elapse(const Duration(milliseconds: 100));
              if (it.host.unanswered == 0) break;
              expect(it.decoded + it.shown + it.acked, isEmpty);
              expect(rows('a'), 2);
            }
            expect(it.decoded + it.shown + it.acked, isEmpty, reason: 'the second question has just been asked');
            async.elapse(const Duration(seconds: 7));
            expect(it.decoded, <String>['u']);
            expect(it.shown, <String>['u']);
            expect(it.acked..sort(), <String>['t', 'u']);
            expect(rows('a'), 0);

            // It has answered: two questions without one are waited for again.
            it.host
              ..taken.add('v')
              ..unanswered = 2;
            it.socket.emit(_text('v', 3));
            async.elapse(const Duration(seconds: 20));
            expect(it.decoded, <String>['u']);
            expect(it.acked, contains('v'));
            expect(rows('a'), 0);
            it.end(async);
          });
        });

        test('and when it never answers (${isSilent ? 'none comes' : 'an error'}), all texts come in after three questions', () async {
          final EventStoreSqlite store = await open('a');
          fakeAsync((FakeAsync async) {
            final _Session it = _Session(store, isBatch: isBatch)
              ..host.isSilent = isSilent
              ..host.unanswered = 1 << 30;
            it.start(async);
            final List<RawInboundEvent> all = <RawInboundEvent>[for (int i = 0; i < 250; i++) _text('e$i', i)];
            all.forEach(it.socket.emit);
            // Each batch has its question, and that its five seconds.
            async.elapse(const Duration(seconds: 32));
            expect(it.shown, <String>[for (final RawInboundEvent text in all) text.id]);
            expect(it.decoded, it.shown);
            expect(rows('a'), 0);
            expect(it.log.where((String line) => line.contains('cannot say what it already took')), hasLength(3));

            // It is still asked, and has its five seconds as before: what it says after 4.9 counts.
            it.socket.emit(_text('live', 1000));
            async.elapse(const Duration(seconds: 6));
            expect(it.shown.last, 'live');
            it.host
              ..unanswered = 0
              ..each = const Duration(milliseconds: 4900)
              ..taken.add('t');
            it.socket.emit(_text('t', 1001));
            async.elapse(const Duration(seconds: 6));
            expect(it.decoded, isNot(contains('t')));
            expect(it.acked, contains('t'));
            it.end(async);
          });
        });
      }

      // In real time: a shutdown waits for the end of its subscriptions, which never comes with fake timers.
      test('the account is left between the storing and the pass: its events wait for it, and the other one never sees them', () async {
        final EventStoreSqlite first = await open('a');
        final EventStoreSqlite second = await open('b');
        final _Session left = _Session(first, isBatch: isBatch)..isLeaseFree = false;
        await left.pipe.start();
        left.socket
          ..emit(_text('t', 1))
          ..emit(_text('u', 2));
        await _until(() => rows('a') == 2);
        expect(await left.pipe.shutdown(), isTrue);
        left.isLeaseFree = true;

        final _Session other = _Session(second, isBatch: isBatch);
        await other.pipe.start();
        other.socket.emit(_text('o', 3));
        await _until(() => other.acked.isNotEmpty && rows('b') == 0);
        for (final List<String> seen in <List<String>>[other.shown, other.acked, other.host.asked]) {
          expect(seen, <String>['o']);
        }
        expect(rows('a'), 2);
        await other.pipe.shutdown();

        final _Session back = _Session(first, isBatch: isBatch)..host.taken.add('t');
        await back.pipe.start();
        await _until(() => back.acked.length == 2 && rows('a') == 0);
        expect(back.decoded, <String>['u']);
        expect(back.shown, <String>['u']);
        expect(back.acked..sort(), <String>['t', 'u']);
        expect(left.decoded + left.shown + left.acked + left.host.asked, isEmpty);
        await back.pipe.shutdown();
      });

      for (final bool isAsking in <bool>[true, false]) {
        test('left while the host ${isAsking ? 'is still thinking' : 'still gets ready'}: its late answer moves nothing', () async {
          final EventStoreSqlite store = await open('a');
          final _Session it = _Session(store, isBatch: isBatch)..host.taken.add('t');
          const Duration late = Duration(milliseconds: 600);
          bool isWaiting = false;
          if (isAsking) {
            it.host.each = late;
          } else {
            it.beforeDecode = (String _) {
              isWaiting = true;
              return Future<bool>.delayed(late, () => false);
            };
          }
          await it.pipe.start();
          it.socket
            ..emit(_text('t', 1))
            ..emit(_text('u', 2));
          await _until(() => isAsking ? it.host.questions > 0 : isWaiting);
          expect(await it.pipe.shutdown(grace: const Duration(milliseconds: 50)), isFalse);
          await Future<void>.delayed(late * 3);
          expect(it.decoded + it.shown + it.acked, isEmpty);
          expect(rows('a'), 2);
        });
      }

      test('one whose decoding failed is asked about again before its retry', () async {
        final EventStoreSqlite store = await open('a');
        fakeAsync((FakeAsync async) {
          final _Session it = _Session(store, isBatch: isBatch)..failNext = true;
          it.start(async);
          it.socket.emit(_text('t', 1));
          async.elapse(const Duration(seconds: 1));
          expect(it.decoded, <String>['t']);
          expect(rows('a'), 1);
          it.host.taken.add('t');
          async.elapse(const Duration(minutes: 1));
          expect(it.decoded, <String>['t'], reason: 'the failed one only');
          expect(it.shown, isEmpty);
          expect(it.acked, <String>['t']);
          expect(rows('a'), 0);
          it.end(async);
        });
      });

      test('one a killed process was at is asked about again after the restart', () async {
        final EventStoreSqlite store = await open('a');
        fakeAsync((FakeAsync async) {
          final _Session killed = _Session(store, isBatch: isBatch)..hangsAtNext = true;
          killed.start(async);
          killed.socket.emit(_text('t', 1));
          async.elapse(const Duration(seconds: 1));
          expect(killed.decoded, <String>['t']);
          killed.end(async);
          final _Session next = _Session(store, isBatch: isBatch)..host.taken.add('t');
          next.start(async);
          async.elapse(const Duration(seconds: 3));
          expect(next.decoded + next.shown, isEmpty);
          expect(next.acked, <String>['t']);
          expect(rows('a'), 0);
          next.end(async);
        });
      });

      test('the host can get ready before each one, not only before the batch, and a halt meanwhile counts', () async {
        final EventStoreSqlite store = await open('a');
        fakeAsync((FakeAsync async) {
          final _Session it = _Session(store, isBatch: isBatch);
          final Completer<bool> ready = Completer<bool>();
          final List<int> openedBefore = <int>[];
          it.beforeDecode = (String _) {
            openedBefore.add(it.decoded.length);
            return openedBefore.length == 2 ? ready.future : Future<bool>.value(false);
          };
          it.start(async);
          for (int i = 0; i < 3; i++) {
            it.socket.emit(_text('e$i', i));
          }
          async.elapse(const Duration(seconds: 3));
          expect(it.decoded, <String>['e0']);
          expect(openedBefore, <int>[0, 1]);
          it.pipe.haltForSuspend();
          ready.complete(false);
          async.elapse(const Duration(seconds: 1));
          expect(it.decoded, <String>['e0'], reason: 'halted while the host got ready');
          expect(rows('a'), 2);
          it.start(async);
          async.elapse(const Duration(seconds: 3));
          expect(it.shown, <String>['e0', 'e1', 'e2']);
          it.end(async);
        });
      });

      for (final bool isSilent in <bool>[true, false]) {
        test('and when it never gets ready (${isSilent ? 'no end' : 'an error'}), all texts come in all the same', () async {
          final EventStoreSqlite store = await open('a');
          fakeAsync((FakeAsync async) {
            final _Session it = _Session(store, isBatch: isBatch);
            bool isReady = false;
            it.beforeDecode = (String _) {
              if (isReady) return Future<bool>.value(false);
              return isSilent ? Completer<bool>().future : Future<bool>.error(StateError('not now'));
            };
            it.start(async);
            final List<String> all = <String>[for (int i = 0; i < 20; i++) 'e$i'];
            for (int i = 0; i < 20; i++) {
              it.socket.emit(_text(all[i], i));
            }
            // Three times five seconds, then half a second for each.
            async.elapse(const Duration(seconds: 27));
            expect(it.shown, all);
            expect(it.decoded, all);
            expect(rows('a'), 0);
            Iterable<String> warned() => it.log.where((String line) => line.contains('was not ready'));
            expect(warned(), hasLength(3));

            // Ready once, and it is waited for as long as before.
            isReady = true;
            it.socket.emit(_text('ready', 100));
            async.elapse(const Duration(seconds: 2));
            isReady = false;
            it.socket.emit(_text('later', 101));
            async.elapse(const Duration(seconds: 3));
            expect(it.shown.last, isSilent ? 'ready' : 'later');
            async.elapse(const Duration(seconds: 4));
            expect((it.shown.last, warned().length), ('later', 4));
            it.end(async);
          });
        });
      }

      test('without that setting everything goes as with a host that is always ready', () async {
        final List<List<String>> ran = <List<String>>[];
        for (final bool isSet in <bool>[false, true]) {
          final EventStoreSqlite store = await open('$isSet');
          fakeAsync((FakeAsync async) {
            final _Session it = _Session(store, isBatch: isBatch, canGetReady: isSet)
              ..host.taken.add('e1')
              ..failNext = true;
            final List<String> steps = <String>[];
            it.onDecode = () => steps.add('${async.elapsed.inSeconds} s: decoded ${it.decoded.last}');
            it.onShown = () => steps.add('${async.elapsed.inSeconds} s: shown ${it.shown.last}');
            it.start(async);
            for (int i = 0; i < 4; i++) {
              it.socket.emit(_text('e$i', i));
            }
            async.elapse(const Duration(minutes: 1));
            expect(it.shown.toSet(), <String>{'e0', 'e2', 'e3'});
            expect(rows('$isSet'), 0);
            // Random ids, and times: the pause between two passes is measured in real time.
            final RegExp varies = RegExp(r'[0-9a-f]{8}-[0-9a-f-]{27}|(?<![a-z0-9])[0-9]+');
            ran.add(<String>[...steps, ...it.acked, for (final String line in it.log) line.replaceAll(varies, '#')]);
            it.end(async);
          });
        }
        expect(ran.first, ran.last);
        expect(ran.first.where((String line) => line.contains('was not ready')), isEmpty);
      });

      test('350 at a start, each in two copies: no question while they are stored, and the first is shown at once', () async {
        final EventStoreSqlite store = await open('a');
        fakeAsync((FakeAsync async) {
          final _Session it = _Session(store, isBatch: isBatch);
          final List<RawInboundEvent> all = <RawInboundEvent>[for (int i = 0; i < 350; i++) _text('e$i', i)];
          it.start(async);
          final Duration before = async.elapsed;
          Duration? first;
          it.onShown = () => first ??= async.elapsed - before;
          all.forEach(it.socket.emit);
          it.server.bring(all);
          async.flushMicrotasks();
          expect(rows('a'), 350);
          expect(it.host.asked.length, lessThanOrEqualTo(100), reason: 'only the first batch, which a pass takes up');
          async.elapse(const Duration(seconds: 20));
          expect(it.shown, <String>[for (int i = 0; i < 350; i++) 'e$i']);
          expect(it.host.asked, it.shown, reason: 'each once, although it came twice');
          expect(it.host.questions, isBatch ? 4 : 350);
          // One question of 4 ms, or a batch of 100, and the 200 ms between two passes. It was behind 700 questions, 2.8 s.
          expect(first, lessThan(isBatch ? const Duration(milliseconds: 300) : const Duration(milliseconds: 700)));
          it.end(async);
        });
      });
    });
  }

  for (final (String, Future<bool> Function()) one in <(String, Future<bool> Function())>[
    ('an error', () => Future<bool>.error(StateError('locked'))),
    ('one thrown at once', () => throw StateError('closed')),
    ('no answer at all', () => Completer<bool>().future),
  ]) {
    test('asked one by one: with ${one.$1} for one of them all wait, and from the third time the answers of the others count', () async {
      final EventStoreSqlite store = await open('a');
      fakeAsync((FakeAsync async) {
        final _Session it = _Session(store, isBatch: false)..host.taken.addAll(<String>['before', 'after']);
        it.host.instead['open'] = one.$2;
        it.start(async);
        it.socket
          ..emit(_text('before', 1))
          ..emit(_text('open', 2))
          ..emit(_text('after', 3))
          ..emit(_text('new', 4));
        async.elapse(const Duration(milliseconds: 900));
        expect(it.decoded + it.acked, isEmpty, reason: 'the one with its answer waits as well');
        async.elapse(const Duration(seconds: 20));
        expect(it.shown, <String>['open', 'new']);
        expect(it.decoded, it.shown);
        expect(it.acked.toSet(), <String>{'before', 'open', 'after', 'new'});
        expect(rows('a'), 0);
        it.end(async);
      });
    });
  }

  test('asked one by one: what the host once said it took is not opened, also when it fails for that one later', () async {
    final EventStoreSqlite store = await open('a');
    fakeAsync((FakeAsync async) {
      final _Session it = _Session(store, isBatch: false);
      int first = 0;
      int second = 0;
      it.host.instead['taken'] = () => first++ == 0 ? Future<bool>.value(true) : Future<bool>.error(StateError('locked'));
      it.host.instead['new'] = () => second++ < 2 ? Future<bool>.error(StateError('locked')) : Future<bool>.value(false);
      it.start(async);
      it.socket
        ..emit(_text('taken', 1))
        ..emit(_text('new', 2));
      async.elapse(const Duration(seconds: 10));
      expect(it.decoded, <String>['new']);
      expect(it.acked.toSet(), <String>{'taken', 'new'});
      expect(first, 1);
      expect(rows('a'), 0);
      it.end(async);
    });
  });

  test('asked one by one: nor when the pass ended before it was dropped, as somebody began to listen', () async {
    final EventStoreSqlite store = await open('a');
    fakeAsync((FakeAsync async) {
      final _Session it = _Session(store, isBatch: false);
      int questions = 0;
      it.host.instead['taken'] = () {
        if (questions++ > 0) return Future<bool>.error(StateError('locked'));
        it.pipe.subscribe(EventChannel.system);
        return Future<bool>.value(true);
      };
      it.start(async);
      it.socket
        ..emit(_text('taken', 1))
        ..emit(_text('new', 2));
      async.elapse(const Duration(seconds: 10));
      expect(it.decoded, <String>['new']);
      expect(it.acked.toSet(), <String>{'taken', 'new'});
      expect(questions, 1);
      expect(rows('a'), 0);
      it.end(async);
    });
  });

  test('asked one by one: what it said before the store was cleared counts for nothing after it', () async {
    final EventStoreSqlite store = await open('a');
    fakeAsync((FakeAsync async) {
      final _Session it = _Session(store, isBatch: false)..host.taken.add('t');
      it.host.instead['open'] = () => Completer<bool>().future;
      it.start(async);
      it.socket
        ..emit(_text('t', 1))
        ..emit(_text('open', 2));
      async.elapse(const Duration(seconds: 1));
      expect(it.host.asked, <String>['t']);
      // As `CommPipe.clearStore` does it, while the other one has no answer yet.
      it.pipe.discardRunning();
      unawaited(store.clear());
      it.host.taken.clear();
      async.elapse(const Duration(seconds: 10));
      it.socket.emit(_text('t', 3));
      async.elapse(const Duration(seconds: 10));
      expect(it.decoded, <String>['t']);
      it.end(async);
    });
  });

  test('one the host takes itself while the pass is at the events before it is not opened any more', () async {
    final EventStoreSqlite store = await open('a');
    fakeAsync((FakeAsync async) {
      final _Session it = _Session(store, isBatch: true);
      final Set<String> meanwhile = <String>{};
      it.beforeDecode = (String id) async => meanwhile.contains(id);
      it.onDecode = () => meanwhile.add('e1');
      it.start(async);
      for (int i = 0; i < 3; i++) {
        it.socket.emit(_text('e$i', i));
      }
      async.elapse(const Duration(seconds: 3));
      expect(it.host.questions, 1);
      expect(it.shown, <String>['e0', 'e2']);
      expect(it.decoded, it.shown);
      expect(it.acked.toSet(), <String>{'e0', 'e1', 'e2'});
      expect(rows('a'), 0);
      it.end(async);
    });
  });

  test('the store names everything it still has something of', () async {
    final EventStoreSqlite store = await open('a');
    for (final String id in <String>['pending', 'claimed', 'failed', 'parked', 'done']) {
      await store.storeInbound(InboundEntry(eventId: id, eventName: 'direct_message', rawData: '{}', senderAddr: 'peer', timestamp: 1));
      if (id != 'pending') await store.markProcessing(id);
    }
    await store.markQuarantined('failed', lastError: 'never');
    await store.markProcessed('done');
    await store.parkDecodedInbound(const <ParkedInboundEntry>[
      ParkedInboundEntry(
        eventId: 'parked',
        eventName: 'direct_message',
        senderAddr: 'peer',
        timestamp: 1,
        payload: <String, dynamic>{},
        awaitsDurableCommit: true,
        origin: ParkedInboundOrigin.row,
      ),
    ]);
    expect(rows('a'), 3);
    expect(await store.heldInboundIds(), <String>{'pending', 'claimed', 'failed', 'parked'});
  });
}

Future<void> _until(bool Function() isSo) async {
  for (final Stopwatch watch = Stopwatch()..start(); !isSo() && watch.elapsed < const Duration(seconds: 10);) {
    await Future<void>.delayed(const Duration(milliseconds: 10));
  }
  expect(isSo(), isTrue);
}

RawInboundEvent _text(String id, int at) =>
    RawInboundEvent(id: id, name: 'direct_message', data: '{"text":"$id"}', senderAddr: 'peer', timestamp: at);

/// The host's database: one reader, so every question waits for the ones before it.
class _Host {
  final Set<String> taken = <String>{};
  final List<String> asked = <String>[];

  /// What an id gets as its answer in place of its own.
  final Map<String, Future<bool> Function()> instead = <String, Future<bool> Function()>{};
  int questions = 0;

  /// How many passes from now on get no answer: an error, or none at all when it [isSilent].
  int unanswered = 0;
  bool isSilent = false;
  bool _isRefusing = false;
  Duration each = const Duration(milliseconds: 4);
  Future<void> _last = Future<void>.value();

  Future<Set<String>> which(List<String> ids) => _answer(ids, () => ids.where(taken.contains).toSet());

  Future<bool> was(String id) => instead[id]?.call() ?? _answer(<String>[id], () => taken.contains(id));

  Future<T> _answer<T>(List<String> ids, T Function() answer) {
    questions++;
    asked.addAll(ids);
    // A pass that asks one by one asks all at once.
    if (unanswered > 0 && !_isRefusing) {
      _isRefusing = true;
      scheduleMicrotask(() {
        unanswered--;
        _isRefusing = false;
      });
    }
    if (_isRefusing) return isSilent ? Completer<T>().future : Future<T>.error(StateError('locked'));
    final Future<T> next = _last.then((_) => Future<void>.delayed(each)).then((_) => answer());
    _last = next.then((_) {}, onError: (_) {});
    return next;
  }
}

/// One account's pipe from its start to its end, as the app builds it: durable content, acknowledged after the decode.
class _Session implements EventCodec {
  _Session(EventStoreSqlite store, {required bool isBatch, bool canGetReady = true}) {
    final CodecRegistry codecs = CodecRegistry()
      ..register(TestEventTypes.directMessage, this)
      ..register(EventType.commPipeAck, const _Plain());
    final Dispatcher dispatcher = Dispatcher();
    pipe = InboundPipe(
      transport: socket,
      fetchTransport: server,
      store: store,
      codecs: codecs,
      dispatcher: dispatcher,
      ackOutbound: OutboundPipe(
        store: InMemoryEventStore(),
        transport: _out,
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      ),
      clock: _time,
      registry: kTestEventTypeRegistry,
      ackAfterDecode: () => true,
      awaitInboundCommit: (EventType _) => true,
      isDurableContent: (EventType _) => true,
      whichHandledElsewhere: isBatch ? host.which : null,
      wasHandledElsewhere: isBatch ? null : host.was,
      acquireDecodeLease: () async => isLeaseFree ? () {} : null,
      beforeDecode: canGetReady ? (String id) => beforeDecode?.call(id) ?? Future<bool>.value(false) : null,
      onLog: (LogLevel _, String line) => log.add(line),
    );
    pipe.subscribe(EventChannel.message).listen((Envelope envelope) {
      shown.add(envelope.id);
      onShown?.call();
      unawaited(pipe.confirmCommitted(envelope.id));
    });
  }

  final MockInboundTransport socket = MockInboundTransport();
  final _Server server = _Server();
  final MockOutboundTransport _out = MockOutboundTransport();
  final _Host host = _Host();
  final _FakeTime _time = _FakeTime();
  late final InboundPipe pipe;
  final List<String> decoded = <String>[];
  final List<String> shown = <String>[];
  final List<String> log = <String>[];
  void Function()? onDecode;
  void Function()? onShown;
  Future<bool> Function(String eventId)? beforeDecode;
  bool isLeaseFree = true;
  bool failNext = false;
  bool hangsAtNext = false;

  /// What was confirmed to the server, each time it was.
  List<String> get acked => <String>[
    for (final OutboundEnvelope e in _out.sentBatches.expand((List<OutboundEnvelope> batch) => batch))
      if (e.type == EventType.commPipeAck.wireValue)
        ...((jsonDecode(e.encodedPayload) as Map<String, dynamic>)['acknowledgedEventUuids'] as List<dynamic>).cast<String>(),
  ];

  void start(FakeAsync async) {
    _time.elapsed = () => async.elapsed;
    unawaited(pipe.start());
    async.elapse(const Duration(milliseconds: 500));
  }

  void end(FakeAsync async) {
    pipe.dispose();
    socket.dispose();
    async.elapse(const Duration(seconds: 10));
  }

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => jsonEncode(payload);

  @override
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required EventType type, String? encryptionType}) {
    final Map<String, dynamic> payload = jsonDecode(encodedPayload) as Map<String, dynamic>;
    decoded.add(payload['text'] as String);
    onDecode?.call();
    if (hangsAtNext) return Completer<Map<String, dynamic>>().future;
    if (failNext) {
      failNext = false;
      return Future<Map<String, dynamic>>.error(StateError('not now'));
    }
    return Future<Map<String, dynamic>>.value(payload);
  }
}

class _Server implements FetchInboundTransport {
  final StreamController<RawInboundEvent> _events = StreamController<RawInboundEvent>.broadcast();

  void bring(List<RawInboundEvent> events) => events.forEach(_events.add);

  @override
  Stream<RawInboundEvent> get events => _events.stream;

  @override
  Future<FetchDrainResult> drainPending({Duration timeout = const Duration(seconds: 10)}) async =>
      const FetchDrainResult(outcome: FetchDrainOutcome.empty);

  @override
  Future<void> dispose() => _events.close();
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

/// Moves with the fake timers.
class _FakeTime implements Clock {
  Duration Function() elapsed = () => Duration.zero;

  @override
  Future<DateTime> now() async => DateTime.utc(2026).add(elapsed());
}
