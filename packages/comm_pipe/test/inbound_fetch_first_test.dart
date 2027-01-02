import 'dart:async';
import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// A start that asks for what waits on the server beside the connection, and asks once more after the subscription.
void main() {
  late _SlowStore store;
  late _Socket socket;
  late _Server server;
  late List<String> shown;

  void withPipe(void Function(FakeAsync async, InboundPipe pipe) check, {FetchInboundTransport? fetch}) {
    fakeAsync((FakeAsync async) {
      store = _SlowStore();
      socket = _Socket();
      server = _Server();
      shown = <String>[];
      final CodecRegistry codecs = CodecRegistry();
      final Dispatcher dispatcher = Dispatcher();
      final StreamSubscription<Envelope> screen = dispatcher.subscribe(EventChannel.message).listen((Envelope e) => shown.add(e.id));
      final InboundPipe pipe = InboundPipe(
        transport: socket,
        fetchTransport: fetch ?? server,
        store: store,
        codecs: codecs,
        dispatcher: dispatcher,
        ackOutbound: OutboundPipe(
          store: InMemoryEventStore(),
          transport: MockOutboundTransport(),
          codecs: codecs,
          statusTracker: StatusTracker(),
          clock: SystemClock(),
          registry: kTestEventTypeRegistry,
        ),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      );
      try {
        check(async, pipe);
      } finally {
        pipe.dispose();
        socket.dispose();
        unawaited(server.dispose());
        unawaited(screen.cancel());
        async.elapse(const Duration(seconds: 30));
      }
    });
  }

  void start(FakeAsync async, InboundPipe pipe) {
    unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
    async.elapse(const Duration(milliseconds: 300));
  }

  test('waiting texts are shown before the channel is subscribed', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      server.waiting.addAll(<RawInboundEvent>[_text('a', 1), _text('b', 2)]);
      start(async, pipe);
      expect(shown, <String>['a', 'b']);
      expect(server.asked, 1);
    });
  });

  test('a socket that never connects: the texts are there, the pipe does not claim to be connected', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.connectError = StateError('no route');
      final List<InboundTransportConnectionState> states = <InboundTransportConnectionState>[];
      final StreamSubscription<InboundTransportConnectionState> seen = pipe.connectionEvents.listen(states.add);
      server.waiting.add(_text('a', 1));
      start(async, pipe);
      async.elapse(const Duration(seconds: 10));
      expect(shown, <String>['a']);
      expect(pipe.isConnected, isFalse);
      expect(states, isNot(contains(InboundTransportConnectionState.connected)));
      unawaited(seen.cancel());
    });
  });

  test('a start after stop fetches again when the connection is unavailable', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.connectError = StateError('no route');
      server.answerAfter = const Duration(seconds: 1);
      start(async, pipe);
      expect(server.asked, 1);

      pipe.stop();
      server.waiting.add(_text('later', 1));
      start(async, pipe);
      async.elapse(const Duration(seconds: 3));

      expect(server.asked, 2);
      expect(shown, <String>['later']);
    });
  });

  test('a failed connection does not end the hold before the early answer is stored', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.connectError = StateError('no route');
      server.answerAfter = const Duration(milliseconds: 600);
      store.inbound.add(
        const InboundEntry(eventId: 'staged', eventName: 'direct_message', rawData: '{}', senderAddr: 'peer', timestamp: 1),
      );
      server.waiting.add(_text('fetched', 2));
      start(async, pipe);
      expect(shown, isEmpty, reason: 'its deletion may be in the answer');
      async.elapse(const Duration(seconds: 1));
      expect(shown, <String>['staged', 'fetched']);
    });
  });

  test('an early answer that comes after the hold ran out is shown at once, and only then the server is asked again', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      final List<int> shownWhenAsked = <int>[];
      server
        ..answerAfter = const Duration(seconds: 2)
        // What is handed over reaches the screen a microtask later.
        ..onAsked = (() => scheduleMicrotask(() => shownWhenAsked.add(shown.length)))
        ..waiting.add(_text('a', 1));
      unawaited(pipe.start(processInterval: const Duration(minutes: 1)));
      socket.subscribed.complete();
      async.elapse(const Duration(milliseconds: 2100));
      expect(shown, <String>['a'], reason: 'no tick is due for a minute');
      expect(shownWhenAsked, <int>[0, 1]);
    });
  });

  test('a text sent between the early answer and the subscription arrives without any replay', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      server.waiting.add(_text('a', 1));
      start(async, pipe);
      server.waiting.add(_text('gap', 2));
      async.elapse(const Duration(seconds: 1));
      expect(shown, <String>['a']);
      socket.subscribed.complete();
      async.elapse(const Duration(seconds: 1));
      expect(shown, <String>['a', 'gap']);
      expect(server.asked, 2);
    });
  });

  test('the fetch after the subscription never joins one that is under way', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      server.answerAfter = const Duration(seconds: 1);
      unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
      async.flushMicrotasks();
      int? count;
      unawaited(pipe.drainPending().then((int value) => count = value));
      async.elapse(const Duration(milliseconds: 500));
      expect(server.asked, 1);
      server.waiting.add(_text('gap', 1));
      socket.subscribed.complete();
      async.elapse(const Duration(milliseconds: 400));
      expect(server.asked, 1);
      async.elapse(const Duration(seconds: 3));
      expect(server.asked, 2);
      expect(count, 1);
      expect(shown, <String>['gap']);
    });
  });

  test('startup fetches again after a later request fails', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      server.answerAfter = const Duration(seconds: 1);
      start(async, pipe);
      socket.subscribed.complete();
      async.flushMicrotasks();
      server
        ..answerAfter = const Duration(milliseconds: 20)
        ..failures = 1
        ..failureKind = 'notJson'
        ..waiting.add(_text('gap', 1));
      unawaited(pipe.drainPending());

      async.elapse(const Duration(seconds: 1));
      expect(server.asked, 3);
      expect(shown, <String>['gap']);
    });
  });

  test('requests after an answer was selected share one following fetch', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.subscribed.complete();
      start(async, pipe);
      expect(server.asked, 2);

      server
        ..answerAfter = const Duration(seconds: 1)
        ..waiting.add(_text('first', 1));
      unawaited(pipe.drainPending());
      async.elapse(const Duration(milliseconds: 100));
      expect(server.waiting, isEmpty);
      server.waiting.addAll(<RawInboundEvent>[_text('later-a', 2), _text('later-b', 3)]);
      final List<int> counts = <int>[];
      unawaited(pipe.drainPending().then(counts.add));
      unawaited(pipe.drainPending().then(counts.add));

      async.elapse(const Duration(seconds: 1));
      expect(counts, isEmpty);
      expect(server.asked, 4);
      async.elapse(const Duration(seconds: 2));
      expect(counts, <int>[2, 2]);
      expect(shown, <String>['first', 'later-a', 'later-b']);
      expect(server.asked, 4);
    });
  });

  test('a reconnect shares the long limit of a queued fetch', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.subscribed.complete();
      start(async, pipe);
      server.answerAfter = const Duration(seconds: 1);
      unawaited(pipe.drainPending());
      async.elapse(const Duration(milliseconds: 100));

      socket.emitConnectionEvent(InboundTransportConnectionState.connecting);
      socket.emitConnectionEvent(InboundTransportConnectionState.connected);
      async.flushMicrotasks();
      server
        ..answerAfter = const Duration(seconds: 7)
        ..waiting.add(_text('later', 1));
      int? count;
      unawaited(pipe.drainPending().then((int value) => count = value));
      socket.emit(const RawInboundEvent(id: 'ok', name: 'pusher:subscription_succeeded', data: '{}', senderAddr: 'server', timestamp: 1));

      async.elapse(const Duration(seconds: 8));
      expect(shown, <String>['later']);
      expect(count, 1);
      expect(server.asked, 4);
    });
  });

  test('a queued fetch survives a connection change seen only by polling', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.subscribed.complete();
      start(async, pipe);
      server.answerAfter = const Duration(seconds: 2);
      unawaited(pipe.drainPending());
      async.flushMicrotasks();
      server.waiting.add(_text('later', 1));
      unawaited(pipe.drainPending());

      socket.setConnected(false);
      async.elapse(const Duration(milliseconds: 300));
      socket.setConnected(true);
      async.elapse(const Duration(seconds: 4));
      expect(server.asked, 4);
      expect(shown, <String>['later']);
    });
  });

  test('reconnects seen by polling share one fetch after the request already sent', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.subscribed.complete();
      start(async, pipe);
      server.answerAfter = const Duration(seconds: 2);

      void reconnect() {
        socket.setConnected(false);
        async.elapse(const Duration(milliseconds: 200));
        socket.setConnected(true);
        async.elapse(const Duration(milliseconds: 200));
      }

      reconnect();
      expect(server.asked, 3);
      server.waiting.add(_text('later', 1));
      reconnect();
      reconnect();
      expect(server.asked, 3);

      async.elapse(const Duration(seconds: 5));
      expect(server.asked, 4);
      expect(shown, <String>['later']);
    });
  });

  test('a queued fetch returns its count while the socket tries to connect again', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.subscribed.complete();
      start(async, pipe);
      server.answerAfter = const Duration(seconds: 1);
      unawaited(pipe.drainPending());
      async.flushMicrotasks();

      socket.setConnected(false);
      socket.emitConnectionEvent(InboundTransportConnectionState.disconnected);
      async.elapse(const Duration(milliseconds: 300));
      server.waiting.add(_text('later', 1));
      int? count;
      unawaited(pipe.drainPending().then((int value) => count = value));
      socket.emitConnectionEvent(InboundTransportConnectionState.connecting);
      async.elapse(const Duration(seconds: 2));
      expect(count, 1);
      expect(server.asked, 4);
      expect(shown, <String>['later']);
    });
  });

  test('a queued fetch brings the remaining page after the first reaches its limit', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.subscribed.complete();
      start(async, pipe);
      server
        ..answerAfter = const Duration(seconds: 5)
        ..pageSize = 2
        ..waiting.addAll(<RawInboundEvent>[_text('first', 1), _text('second', 2), _text('rest', 3)]);
      int? first;
      unawaited(pipe.drainPending().then((int value) => first = value));
      async.flushMicrotasks();
      server
        ..answerAfter = const Duration(milliseconds: 20)
        ..pageSize = null;
      int? next;
      unawaited(pipe.drainPending().then((int value) => next = value));

      socket.emitConnectionEvent(InboundTransportConnectionState.disconnected);
      async.elapse(const Duration(seconds: 6));
      expect(first, 2);
      expect(next, 1);
      expect(shown, <String>['first', 'second', 'rest']);
      expect(server.asked, 4);
    });
  });

  for (final (String action, void Function(InboundPipe) cancel) in <(String, void Function(InboundPipe))>[
    ('a stop', (InboundPipe pipe) => pipe.stop()),
    ('a suspend', (InboundPipe pipe) => pipe.haltForSuspend()),
  ]) {
    test('$action cancels a following fetch', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        socket.subscribed.complete();
        start(async, pipe);
        server.answerAfter = const Duration(seconds: 1);
        unawaited(pipe.drainPending());
        async.elapse(const Duration(milliseconds: 100));
        int? count;
        unawaited(pipe.drainPending().then((int value) => count = value));

        cancel(pipe);
        async.flushMicrotasks();
        expect(count, 0);
        async.elapse(const Duration(seconds: 2));
        expect(server.asked, 3);
      });
    });
  }

  test('the same text in both answers is shown once', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      server.keeps = true;
      server.waiting.add(_text('a', 1));
      unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
      socket.subscribed.complete();
      async.elapse(const Duration(seconds: 8));
      expect(server.asked, 2);
      expect(server.given, <String>['a', 'a']);
      expect(shown, <String>['a']);
    });
  });

  test('the wait for the first texts has its limit: what comes again meanwhile is still shown once, in order', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      final List<String> texts = <String>[for (int i = 10; i < 30; i++) 't$i'];
      final List<int> shownWhenAsked = <int>[];
      store.perText = const Duration(milliseconds: 400);
      server
        ..keeps = true
        ..onAsked = (() => shownWhenAsked.add(shown.length))
        ..waiting.addAll(<RawInboundEvent>[for (final (int i, String id) in texts.indexed) _text(id, i + 1)]);
      unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
      socket.subscribed.complete();
      async.elapse(const Duration(seconds: 30));
      expect(shownWhenAsked, <Matcher>[equals(0), lessThan(texts.length)], reason: 'asked again before all are shown');
      expect(server.given, <String>[...texts, ...texts]);
      expect(shown, texts);
    });
  });

  test(
    'a long queue on a slow line: page after page is shown, and the second question brings what they missed and no more than the last of them again',
    () {
      final List<int> times = <int>[for (int i = 10; i < 210; i++) i];
      final List<List<int>> answers = <List<int>>[];
      final List<String?> askedFrom = <String?>[];
      final List<int> shownBySecond = <int>[];
      final HttpFetchInboundTransport pages = HttpFetchInboundTransport(
        config: HttpFetchInboundTransportConfig(
          endpoint: Uri.parse('https://example.test/api/v3/events'),
          get: ({required Uri uri, required Map<String, String> headers, required Duration timeout}) async {
            final String? after = uri.queryParameters['after'];
            final int limit = int.parse(uri.queryParameters['limit']!);
            askedFrom.add(after);
            final List<int> behind = times.where((int time) => time > int.parse(after ?? '0')).toList()..sort();
            final List<int> page = behind.take(limit).toList();
            answers.add(page);
            await Future<void>.delayed(const Duration(seconds: 2));
            return HttpFetchGetResponse(
              statusCode: 200,
              body: jsonEncode(<String, Object?>{
                'data': <String, Object?>{
                  'events': <Object?>[
                    for (final int time in page)
                      <String, Object?>{'uuid': 't$time', 'type': 'direct_message', 'sender': 'peer', 'payload': '{}', 'timestamp': time},
                  ],
                  if (behind.length > limit) 'next': '${page.last}',
                },
              }),
            );
          },
        ),
      );
      withPipe((FakeAsync async, InboundPipe pipe) {
        unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
        socket.subscribed.complete();
        for (int second = 1; second <= 12; second++) {
          async.elapse(const Duration(seconds: 1));
          shownBySecond.add(shown.length);
          // What is shown is acknowledged, and the server forgets it.
          times.removeWhere((int time) => shown.contains('t$time'));
          // Another pod stores a text with an earlier time while the pages are read.
          if (second == 3) times.add(1);
        }
        expect(shownBySecond.take(7), <int>[0, 0, 50, 50, 150, 150, 200]);
        expect(askedFrom, <String?>[
          null,
          '59',
          '159',
          null,
          '208',
        ], reason: 'the second question starts at the front, once the pages are in');
        // Only the last page is not acknowledged yet by then, and its last text is before its turn comes.
        expect(answers.skip(3).expand((List<int> page) => page), <int>[1, for (int i = 160; i < 209; i++) i]);
        expect(shown, <String>[for (int i = 10; i < 210; i++) 't$i', 't1']);
      }, fetch: pages);
    },
  );

  test('a failed early fetch leaves the work to the one after the subscription', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      server.failures = 1;
      server.waiting.add(_text('a', 1));
      start(async, pipe);
      expect(shown, isEmpty);
      socket.subscribed.complete();
      async.elapse(const Duration(seconds: 1));
      expect(server.asked, 2);
      expect(shown, <String>['a']);
    });
  });

  test('a deletion that only the second answer holds reaches the app after its text', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      server.waiting.add(_text('a', 1));
      start(async, pipe);
      server.waiting.add(_text('deletes-a', 2));
      socket.subscribed.complete();
      async.elapse(const Duration(seconds: 1));
      expect(shown, <String>['a', 'deletes-a']);
    });
  });

  test('what arrives before the second answer waits for it, and then needs no tick', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      server.waiting.add(_text('a', 1));
      unawaited(pipe.start(processInterval: const Duration(minutes: 1)));
      async.elapse(const Duration(seconds: 1));
      expect(shown, <String>['a']);
      server.waiting.add(_text('gap', 2));
      socket.emit(_text('newer', 3));
      async.elapse(const Duration(seconds: 1));
      expect(shown, <String>['a'], reason: 'the server may still hold something older');
      socket.subscribed.complete();
      async.elapse(const Duration(seconds: 1));
      expect(shown, <String>['a', 'gap', 'newer']);
      socket.emit(_text('later', 4));
      async.elapse(const Duration(milliseconds: 500));
      expect(shown, <String>['a', 'gap', 'newer', 'later']);
    });
  });

  test('without a connection what arrives does not wait for a second answer that never comes', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.connectError = StateError('no route');
      server.waiting.add(_text('a', 1));
      unawaited(pipe.start(processInterval: const Duration(minutes: 1)));
      async.elapse(const Duration(seconds: 1));
      socket.emit(_text('b', 2));
      async.elapse(const Duration(milliseconds: 500));
      expect(shown, <String>['a', 'b']);
    });
  });

  test('stop() before the early answer: nothing is shown, and the next start brings it', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      server
        ..keeps = true
        ..answerAfter = const Duration(seconds: 1)
        ..waiting.add(_text('a', 1));
      unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
      async.elapse(const Duration(milliseconds: 100));
      pipe.stop();
      async.elapse(const Duration(seconds: 2));
      expect(shown, isEmpty);
      socket.subscribed = Completer<void>()..complete();
      unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
      async.elapse(const Duration(seconds: 10));
      expect(shown, <String>['a']);
    });
  });

  test('pause and resume delivers the remaining pages of a running fetch', () {
    int requests = 0;
    final HttpFetchInboundTransport pages = HttpFetchInboundTransport(
      config: HttpFetchInboundTransportConfig(
        endpoint: Uri.parse('https://example.test/api/v3/events'),
        get: ({required Uri uri, required Map<String, String> headers, required Duration timeout}) async {
          if (++requests > 3) return const HttpFetchGetResponse(statusCode: 200, body: '');
          final int page = int.parse(uri.queryParameters['after'] ?? '0') + 1;
          await Future<void>.delayed(const Duration(seconds: 3));
          final event = {'uuid': 'page-$page', 'type': 'direct_message', 'sender': 'peer', 'payload': '{}', 'timestamp': page};
          return HttpFetchGetResponse(
            statusCode: 200,
            body: jsonEncode({'data': {'events': [event], if (page < 3) 'next': '$page'}}),
          );
        },
      ),
    );
    addTearDown(pages.dispose);
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.subscribed.complete();
      start(async, pipe);
      async.elapse(const Duration(seconds: 3));
      pipe.stop();
      pipe.haltForSuspend();
      start(async, pipe);

      async.elapse(const Duration(seconds: 3));
      expect(requests, 3);
      expect(shown, contains('page-2'));
      async.elapse(const Duration(seconds: 3));
      expect(shown, containsAllInOrder(<String>['page-1', 'page-2', 'page-3']));
    }, fetch: pages);
  });

  test('a restart in the same turn sends its own request while a pass is running', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.subscribed.complete();
      start(async, pipe);
      store.perText = const Duration(seconds: 1);
      socket.emit(_text('processing', 1));
      async.elapse(const Duration(milliseconds: 500));
      expect(shown, isEmpty);

      unawaited(pipe.drainPending());
      expect(server.asked, 2);
      pipe.stop();
      socket.connectError = StateError('no route');
      unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));

      async.flushMicrotasks();
      expect(server.asked, 3);
    });
  });

  test('an answer after the joined wait and a stop is fetched again on restart', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      socket.subscribed.complete();
      start(async, pipe);
      server
        ..keeps = true
        ..answerAfter = const Duration(seconds: 8);
      unawaited(pipe.drainPending(timeout: const Duration(seconds: 9)));
      async.flushMicrotasks();
      server
        ..answerAfter = const Duration(seconds: 3)
        ..waiting.add(_text('later', 1));
      int? count;
      unawaited(pipe.drainPending().then((int value) {
        count = value;
        pipe.stop();
      }));
      async.elapse(const Duration(seconds: 12));
      expect(count, 0);
      expect(server.asked, 4);
      expect(server.given, <String>['later']);
      expect(store.inbound, isEmpty);
      expect(socket.acceptedEvents, isEmpty);
      expect(shown, isEmpty);

      server
        ..keeps = false
        ..answerAfter = const Duration(milliseconds: 20);
      start(async, pipe);
      expect(server.given, <String>['later', 'later']);
      expect(shown, <String>['later']);
    });
  });

  group('AM-5356: how long a fetch may take', () {
    late _Timed timed;

    /// A pipe whose two fetches of the start are through; what they were given is in [timed].
    void started(void Function(FakeAsync async, InboundPipe pipe) check) {
      timed = _Timed();
      withPipe((FakeAsync async, InboundPipe pipe) {
        socket.subscribed.complete();
        start(async, pipe);
        expect(timed.limits, <Duration>[const Duration(minutes: 2), const Duration(minutes: 2)]);
        timed.limits.clear();
        check(async, pipe);
      }, fetch: timed);
    }

    test('a caller gives its own time; what is left of a long queue then comes with one of the pipe', () {
      started((FakeAsync async, InboundPipe pipe) {
        timed.answers.add((const Duration(seconds: 3), 50, 'overallLimit'));
        int? told;
        unawaited(pipe.drainPending(timeout: const Duration(seconds: 3)).then((int value) => told = value));
        async.elapse(const Duration(seconds: 4));
        expect(told, 50);
        expect(timed.limits, <Duration>[const Duration(seconds: 3), const Duration(minutes: 2)]);
      });
    });

    test('so it does when all that came was unreadable', () {
      started((FakeAsync async, InboundPipe pipe) {
        timed
          ..skipped = 50
          ..answers.add((const Duration(seconds: 5), 0, 'overallLimit'));
        unawaited(pipe.drainPending());
        async.elapse(const Duration(seconds: 6));
        expect(timed.limits, <Duration>[const Duration(seconds: 5), const Duration(minutes: 2)]);
      });
    });

    test('a caller whose fetch brought nothing, or failed, starts no further one at once (AM-5699)', () {
      started((FakeAsync async, InboundPipe pipe) {
        timed.answers.addAll(<(Duration, int, String?)>[
          (const Duration(seconds: 3), 0, 'overallLimit'),
          (const Duration(seconds: 1), 50, 'repeatedPlace'),
        ]);
        unawaited(pipe.drainPending());
        async.elapse(const Duration(milliseconds: 3900));
        expect(timed.limits, <Duration>[const Duration(seconds: 5)]);
        async.elapse(const Duration(seconds: 20));
        expect(timed.limits, <Duration>[const Duration(seconds: 5), const Duration(minutes: 2)]);
        unawaited(pipe.drainPending());
        async.elapse(const Duration(seconds: 20));
        expect(timed.limits, hasLength(3), reason: 'a place that comes again is not asked for again');
      });
    });

    test('a caller who joins a long fetch waits ten seconds at most, and the fetch goes on', () {
      started((FakeAsync async, InboundPipe pipe) {
        timed.answers.add((const Duration(seconds: 90), 50, null));
        unawaited(pipe.drainPending(timeout: const Duration(minutes: 2)));
        async.elapse(const Duration(seconds: 1));
        int? told;
        unawaited(pipe.drainPending(timeout: const Duration(seconds: 3)).then((int value) => told = value));
        async.elapse(const Duration(milliseconds: 9900));
        expect(told, isNull);
        async.elapse(const Duration(milliseconds: 200));
        expect(told, 0);
        expect(timed.limits, hasLength(1));
      });
    });

    test('the joined wait covers both the earlier fetch and the following one', () {
      started((FakeAsync async, InboundPipe pipe) {
        timed.answers.addAll(<(Duration, int, String?)>[
          (const Duration(seconds: 8), 0, null),
          (const Duration(seconds: 3), 1, null),
        ]);
        unawaited(pipe.drainPending(timeout: const Duration(minutes: 2)));
        async.elapse(const Duration(milliseconds: 100));
        int? count;
        unawaited(pipe.drainPending().then((int value) => count = value));
        async.elapse(const Duration(milliseconds: 9900));
        expect(count, isNull);
        async.elapse(const Duration(milliseconds: 200));
        expect(count, 0);
        expect(timed.limits, <Duration>[const Duration(minutes: 2), const Duration(minutes: 2)]);
      });
    });
  });
}

RawInboundEvent _text(String id, int at) => RawInboundEvent(id: id, name: 'direct_message', data: '{}', senderAddr: 'peer', timestamp: at);

/// Writes as slowly as a database, so a second copy can meet the first one still being saved.
class _SlowStore extends InMemoryEventStore {
  Duration perText = Duration.zero;

  /// In the order the SQLite store gives them.
  @override
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs}) async {
    final List<InboundEntry> all = await super.getPendingInbound(limit: 1 << 30, nowMs: nowMs);
    all.sort((InboundEntry a, InboundEntry b) => a.timestamp.compareTo(b.timestamp));
    return all.take(limit).toList();
  }

  @override
  Future<bool> markProcessing(String eventId) async {
    if (perText > Duration.zero) await Future<void>.delayed(perText);
    return super.markProcessing(eventId);
  }

  @override
  Future<void> storeInbound(InboundEntry entry) async {
    await Future<void>.delayed(const Duration(milliseconds: 20));
    await super.storeInbound(entry);
  }
}

class _Socket extends MockInboundTransport {
  Completer<void> subscribed = Completer<void>();
  Object? connectError;

  @override
  Future<void> connect() async {
    final Object? error = connectError;
    if (error != null) throw error;
    await super.connect();
  }

  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) => subscribed.future;
}

/// The mailbox: it answers with what waits when it is ASKED, some time later.
class _Server implements FetchInboundTransport {
  final StreamController<RawInboundEvent> _events = StreamController<RawInboundEvent>.broadcast();
  final List<RawInboundEvent> waiting = <RawInboundEvent>[];
  final List<String> given = <String>[];
  int asked = 0;
  void Function()? onAsked;
  int failures = 0;
  String? failureKind;
  int? pageSize;

  /// The acks are late: the next answer holds the same texts again.
  bool keeps = false;
  Duration answerAfter = const Duration(milliseconds: 20);

  @override
  Stream<RawInboundEvent> get events => _events.stream;

  @override
  Future<FetchDrainResult> drainPending({Duration timeout = const Duration(seconds: 10)}) async {
    asked++;
    onAsked?.call();
    if (answerAfter > timeout) {
      await Future<void>.delayed(timeout);
      return const FetchDrainResult(outcome: FetchDrainOutcome.timedOut, errorKind: 'overallLimit');
    }
    final bool fails = failures > 0;
    if (fails) failures--;
    final List<RawInboundEvent> answer = waiting.take(pageSize ?? waiting.length).toList();
    final bool hasMore = answer.length < waiting.length;
    if (!fails && !keeps) waiting.removeRange(0, answer.length);
    await Future<void>.delayed(answerAfter);
    if (fails) return FetchDrainResult(outcome: FetchDrainOutcome.transportError, errorKind: failureKind);
    for (final RawInboundEvent event in answer) {
      given.add(event.id);
      _events.add(event);
    }
    return FetchDrainResult(
      outcome: hasMore ? FetchDrainOutcome.timedOut : (answer.isEmpty ? FetchDrainOutcome.empty : FetchDrainOutcome.drained),
      emitted: answer.length,
      available: answer.length,
      errorKind: hasMore ? 'overallLimit' : null,
    );
  }

  @override
  Future<void> dispose() => _events.close();
}

/// Answers as told: after how long, with how many events, and what kept it from the end.
class _Timed implements FetchInboundTransport {
  final StreamController<RawInboundEvent> _events = StreamController<RawInboundEvent>.broadcast();
  final List<Duration> limits = <Duration>[];
  int skipped = 0;
  final List<(Duration, int, String?)> answers = <(Duration, int, String?)>[];

  @override
  Stream<RawInboundEvent> get events => _events.stream;

  @override
  Future<FetchDrainResult> drainPending({Duration timeout = const Duration(seconds: 10)}) async {
    limits.add(timeout);
    if (answers.isEmpty) return const FetchDrainResult(outcome: FetchDrainOutcome.empty);
    final (Duration after, int emitted, String? errorKind) = answers.removeAt(0);
    await Future<void>.delayed(after);
    return FetchDrainResult(
      outcome: switch (errorKind) {
        null => FetchDrainOutcome.drained,
        'overallLimit' => FetchDrainOutcome.timedOut,
        _ => FetchDrainOutcome.transportError,
      },
      emitted: emitted,
      available: emitted,
      skipped: skipped,
      errorKind: errorKind,
    );
  }

  @override
  Future<void> dispose() => _events.close();
}
