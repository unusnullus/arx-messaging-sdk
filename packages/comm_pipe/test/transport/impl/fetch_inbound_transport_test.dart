import 'dart:async';
import 'dart:convert';
import 'dart:math' as math;

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

class _FakeGet {
  final List<({Uri uri, Map<String, String> headers, Duration timeout})> calls =
      <({Uri uri, Map<String, String> headers, Duration timeout})>[];
  HttpFetchGetResponse Function(int callIndex)? respond;
  Duration? delay;
  Object? error;

  Future<HttpFetchGetResponse> call({required Uri uri, required Map<String, String> headers, required Duration timeout}) async {
    final int index = calls.length;
    calls.add((uri: uri, headers: headers, timeout: timeout));
    if (delay != null) await Future<void>.delayed(delay!);
    if (error != null) throw error!;
    return respond?.call(index) ?? const HttpFetchGetResponse(statusCode: 200, body: '{"data":{"events":[]}}');
  }
}

HttpFetchGetResponse _ok(List<Map<String, dynamic>> events) {
  return HttpFetchGetResponse(
    statusCode: 200,
    body: jsonEncode(<String, dynamic>{
      'status': 200,
      'success': true,
      'data': <String, dynamic>{'events': events},
    }),
  );
}

void main() {
  group('HttpFetchInboundTransport', () {
    final Uri endpoint = Uri.parse('https://example.test/api/v3/events');
    late _FakeGet getter;
    late HttpFetchInboundTransport transport;

    setUp(() {
      getter = _FakeGet();
      transport = HttpFetchInboundTransport(
        config: HttpFetchInboundTransportConfig(
          endpoint: endpoint,
          get: getter.call,
          headersProvider: () => <String, String>{'x-skip-touch': 'true'},
          nowMs: () => 5555,
        ),
      );
    });

    tearDown(() async {
      await transport.dispose();
    });

    test('malformed fetch entries, JSON and transport errors stay out of logs', () async {
      final logs = <String>[];
      final fetch = HttpFetchInboundTransport(
        config: HttpFetchInboundTransportConfig(
          endpoint: Uri.parse('https://example.test/events?token=private-token'),
          get: getter.call,
          onLog: (level, message) => logs.add(message),
        ),
      );
      addTearDown(fetch.dispose);
      getter.respond = (_) =>
          const HttpFetchGetResponse(statusCode: 200, body: '{"data":{"events":["private-raw",{"payload":"private-entry"}]}}');
      expect((await fetch.drainPending()).emitted, 0);
      getter.respond = (_) => const HttpFetchGetResponse(statusCode: 200, body: 'private-invalid-json');
      expect((await fetch.drainPending()).emitted, 0);
      getter.error = StateError('private-exception');
      expect((await fetch.drainPending()).outcome, FetchDrainOutcome.transportError);
      expect(logs.join(), contains('entry skipped'));
      expect(logs.join(), contains('StateError'));
      expect(logs.join(), isNot(contains('private-')));
    });

    test('parses a fully-populated event into a RawInboundEvent', () async {
      getter.respond = (_) => _ok(<Map<String, dynamic>>[
        <String, dynamic>{
          'uuid': 'evt-1',
          'type': 'direct_message',
          'sender': 'addr-1',
          'payload': 'opaque',
          'timestamp': 1700,
          'seqno': 7,
          'is_busy': true,
        },
      ]);

      final List<RawInboundEvent> received = <RawInboundEvent>[];
      transport.events.listen(received.add);

      final FetchDrainResult drain = await transport.drainPending();
      await Future<void>.delayed(Duration.zero);

      expect(drain.emitted, 1);
      expect(received, hasLength(1));
      final RawInboundEvent first = received.single;
      expect(first.id, 'evt-1');
      expect(first.name, 'direct_message');
      expect(first.senderAddr, 'addr-1');
      expect(first.data, 'opaque');
      expect(first.timestamp, 1700);
      expect(first.seqno, 7);
      expect(first.isBusy, isTrue);
    });

    test('applies senderAddrResolver to derive a device-scoped senderAddr from a sibling field', () async {
      final HttpFetchInboundTransport resolverTransport = HttpFetchInboundTransport(
        config: HttpFetchInboundTransportConfig(
          endpoint: endpoint,
          get: getter.call,
          headersProvider: () => <String, String>{'x-skip-touch': 'true'},
          nowMs: () => 5555,
          senderAddrResolver: (String base, Map<String, dynamic> entry) {
            final Object? token = entry['installation_token'];
            return (token is String && token.isNotEmpty && base.isNotEmpty) ? '$base::$token' : base;
          },
        ),
      );
      getter.respond = (_) => _ok(<Map<String, dynamic>>[
        <String, dynamic>{'uuid': 'e1', 'type': 'direct_message', 'sender': 'addr-1', 'installation_token': 'tok1', 'payload': 'p'},
        <String, dynamic>{'uuid': 'e2', 'type': 'direct_message', 'sender': 'addr-2', 'payload': 'p'},
      ]);
      final List<RawInboundEvent> received = <RawInboundEvent>[];
      resolverTransport.events.listen(received.add);

      await resolverTransport.drainPending();
      await Future<void>.delayed(Duration.zero);

      expect(received.map((RawInboundEvent e) => e.senderAddr), <String>['addr-1::tok1', 'addr-2']);
      await resolverTransport.dispose();
    });

    test('defaults timestamp to nowMs() and isBusy to false when absent', () async {
      getter.respond = (_) => _ok(<Map<String, dynamic>>[
        <String, dynamic>{'uuid': 'e2', 'type': 'message_ack', 'sender': 's', 'payload': ''},
      ]);

      final List<RawInboundEvent> received = <RawInboundEvent>[];
      transport.events.listen(received.add);

      await transport.drainPending();
      await Future<void>.delayed(Duration.zero);

      expect(received.single.timestamp, 5555);
      expect(received.single.isBusy, isFalse);
      expect(received.single.seqno, isNull);
    });

    test('emits 0 and stays silent when the events list is empty', () async {
      getter.respond = (_) => _ok(<Map<String, dynamic>>[]);

      final List<RawInboundEvent> received = <RawInboundEvent>[];
      transport.events.listen(received.add);

      final FetchDrainResult drain = await transport.drainPending();
      await Future<void>.delayed(Duration.zero);

      expect(drain.emitted, 0);
      expect(received, isEmpty);
    });

    test('returns 0 on non-2xx status', () async {
      getter.respond = (_) => const HttpFetchGetResponse(statusCode: 500, body: 'oops');
      expect((await transport.drainPending()).emitted, 0);
    });

    test('returns 0 on empty body', () async {
      getter.respond = (_) => const HttpFetchGetResponse(statusCode: 200, body: '   ');
      expect((await transport.drainPending()).emitted, 0);
    });

    test('returns 0 on malformed JSON', () async {
      getter.respond = (_) => const HttpFetchGetResponse(statusCode: 200, body: 'not-json');
      expect((await transport.drainPending()).emitted, 0);
    });

    test('skips entries with missing required fields but still emits the rest', () async {
      getter.respond = (_) => _ok(<Map<String, dynamic>>[
        <String, dynamic>{'type': 'oops_no_uuid', 'sender': 's', 'payload': ''},
        <String, dynamic>{'uuid': 'good', 'type': 'direct_message', 'sender': 's', 'payload': 'p'},
      ]);

      final List<RawInboundEvent> received = <RawInboundEvent>[];
      transport.events.listen(received.add);

      expect((await transport.drainPending()).emitted, 1);
      await Future<void>.delayed(Duration.zero);
      expect(received.single.id, 'good');
    });

    test('swallows errors thrown by the get callback', () async {
      getter.error = StateError('boom');
      expect((await transport.drainPending()).emitted, 0);
    });

    test('coalesces concurrent drainPending calls onto a single GET', () async {
      getter.delay = const Duration(milliseconds: 50);
      getter.respond = (_) => _ok(<Map<String, dynamic>>[
        <String, dynamic>{'uuid': 'a', 'type': 't', 'sender': 's', 'payload': 'p'},
      ]);

      final List<FetchDrainResult> results = await Future.wait(<Future<FetchDrainResult>>[
        transport.drainPending(),
        transport.drainPending(),
      ]);

      expect(results.map((FetchDrainResult r) => r.emitted).toList(), <int>[1, 1]);
      expect(getter.calls, hasLength(1));
    });

    test('a sequential drainPending after the first completes does NOT coalesce', () async {
      getter.respond = (_) => _ok(<Map<String, dynamic>>[]);
      await transport.drainPending();
      await transport.drainPending();
      expect(getter.calls, hasLength(2));
    });

    test('honours a per-call timeout that is shorter than the config timeout', () async {
      getter.delay = const Duration(seconds: 5);
      getter.respond = (_) => _ok(<Map<String, dynamic>>[
        <String, dynamic>{'uuid': 'a', 'type': 't', 'sender': 's', 'payload': 'p'},
      ]);

      final FetchDrainResult drain = await transport.drainPending(timeout: const Duration(milliseconds: 30));
      expect(drain.emitted, 0);
    });

    test('passes resolved headers including accept and headersProvider entries', () async {
      getter.respond = (_) => _ok(<Map<String, dynamic>>[]);
      await transport.drainPending();
      expect(getter.calls.single.headers['accept'], 'application/json');
      expect(getter.calls.single.headers['x-skip-touch'], 'true');
      expect(getter.calls.single.uri, endpoint.replace(queryParameters: <String, String>{'limit': '50'}));
    });

    test('after dispose, drainPending returns 0 without calling the get function', () async {
      await transport.dispose();
      expect((await transport.drainPending()).emitted, 0);
      expect(getter.calls, isEmpty);
    });

    test('dispose is idempotent', () async {
      await transport.dispose();
      await transport.dispose();
    });

    // ── PRD-CP-41 §B4 — _parse defensive paths ─────────────────────────

    group('PRD-CP-41 B4: _parse defensive paths', () {
      test('returns 0 when top-level is not a JSON object', () async {
        getter.respond = (_) => const HttpFetchGetResponse(statusCode: 200, body: '[1, 2, 3]');
        expect((await transport.drainPending()).emitted, 0);
      });

      test('returns 0 when data is not a Map — and stays `empty`, not a failure (AM-3269 §6)', () async {
        getter.respond = (_) => const HttpFetchGetResponse(statusCode: 200, body: '{"data": "not-a-map"}');
        final FetchDrainResult result = await transport.drainPending();
        expect(result.emitted, 0);
        // AM-3269 deliberately did NOT promote this to a failure: this path
        // logs nothing today, so there is no field evidence that a server
        // build does not answer this way legitimately. Promoting it would be
        // alert noise. Change it only with that evidence in hand. It IS
        // tagged, so the metric can show how often it really happens.
        expect(result.outcome, FetchDrainOutcome.empty);
        expect(result.isComplete, isTrue);
        expect(result.errorKind, 'noDataMap');
      });

      test('returns 0 when data.events is not a List — and stays `empty`, not a failure (AM-3269 §6)', () async {
        getter.respond = (_) => const HttpFetchGetResponse(statusCode: 200, body: '{"data": {"events": "nope"}}');
        final FetchDrainResult result = await transport.drainPending();
        expect(result.emitted, 0);
        expect(result.outcome, FetchDrainOutcome.empty);
        expect(result.isComplete, isTrue);
        expect(result.errorKind, 'noEventsList');
      });

      test('skips entries that are not Maps but emits the rest', () async {
        getter.respond = (_) => HttpFetchGetResponse(
          statusCode: 200,
          body: jsonEncode(<String, dynamic>{
            'data': <String, dynamic>{
              'events': <dynamic>[
                'string-instead-of-map',
                42,
                <String, dynamic>{'uuid': 'good', 'type': 'direct_message', 'sender': 's', 'payload': 'p'},
              ],
            },
          }),
        );

        final List<RawInboundEvent> received = <RawInboundEvent>[];
        transport.events.listen(received.add);

        expect((await transport.drainPending()).emitted, 1);
        await Future<void>.delayed(Duration.zero);
        expect(received.single.id, 'good');
      });

      test('skips entry when payload is missing (mapEntry rejection)', () async {
        getter.respond = (_) => _ok(<Map<String, dynamic>>[
          <String, dynamic>{'uuid': 'p1', 'type': 'direct_message', 'sender': 's' /* no payload */},
        ]);
        expect((await transport.drainPending()).emitted, 0);
      });

      test('skips entry when sender is empty string', () async {
        // _mapEntry rejects empty id/name but sender empty-string is
        // a separate bucket; locking in current behaviour: empty
        // string sender is _accepted_ (only null is rejected). If
        // semantics ever change, this test will fail loudly.
        getter.respond = (_) => _ok(<Map<String, dynamic>>[
          <String, dynamic>{'uuid': 'es1', 'type': 'direct_message', 'sender': '', 'payload': 'p'},
        ]);
        final List<RawInboundEvent> received = <RawInboundEvent>[];
        transport.events.listen(received.add);
        expect((await transport.drainPending()).emitted, 1);
        await Future<void>.delayed(Duration.zero);
        expect(received.single.senderAddr, '');
      });

      test('skips entry when uuid is empty string', () async {
        getter.respond = (_) => _ok(<Map<String, dynamic>>[
          <String, dynamic>{'uuid': '', 'type': 'direct_message', 'sender': 's', 'payload': 'p'},
        ]);
        expect((await transport.drainPending()).emitted, 0);
      });
    });

    // ── PRD-CP-41 §B5 — _mapEntry type coercions ───────────────────────

    group('PRD-CP-41 B5: _mapEntry type coercions', () {
      test('seqno parses from string', () async {
        getter.respond = (_) => _ok(<Map<String, dynamic>>[
          <String, dynamic>{'uuid': 's1', 'type': 'direct_message', 'sender': 's', 'payload': 'p', 'seqno': '99'},
        ]);
        final List<RawInboundEvent> received = <RawInboundEvent>[];
        transport.events.listen(received.add);

        await transport.drainPending();
        await Future<void>.delayed(Duration.zero);
        expect(received.single.seqno, 99);
      });

      test('seqno parses from double via round()', () async {
        getter.respond = (_) => _ok(<Map<String, dynamic>>[
          <String, dynamic>{'uuid': 's2', 'type': 'direct_message', 'sender': 's', 'payload': 'p', 'seqno': 12.6},
        ]);
        final List<RawInboundEvent> received = <RawInboundEvent>[];
        transport.events.listen(received.add);

        await transport.drainPending();
        await Future<void>.delayed(Duration.zero);
        expect(received.single.seqno, 13);
      });

      test('is_busy parses from numeric 1', () async {
        getter.respond = (_) => _ok(<Map<String, dynamic>>[
          <String, dynamic>{'uuid': 'b1', 'type': 'direct_message', 'sender': 's', 'payload': 'p', 'is_busy': 1},
        ]);
        final List<RawInboundEvent> received = <RawInboundEvent>[];
        transport.events.listen(received.add);

        await transport.drainPending();
        await Future<void>.delayed(Duration.zero);
        expect(received.single.isBusy, isTrue);
      });

      test('is_busy parses from string "false"', () async {
        getter.respond = (_) => _ok(<Map<String, dynamic>>[
          <String, dynamic>{'uuid': 'b2', 'type': 'direct_message', 'sender': 's', 'payload': 'p', 'is_busy': 'FALSE'},
        ]);
        final List<RawInboundEvent> received = <RawInboundEvent>[];
        transport.events.listen(received.add);

        await transport.drainPending();
        await Future<void>.delayed(Duration.zero);
        expect(received.single.isBusy, isFalse);
      });

      test('timestamp parses from numeric string', () async {
        getter.respond = (_) => _ok(<Map<String, dynamic>>[
          <String, dynamic>{'uuid': 't1', 'type': 'direct_message', 'sender': 's', 'payload': 'p', 'timestamp': '12345'},
        ]);
        final List<RawInboundEvent> received = <RawInboundEvent>[];
        transport.events.listen(received.add);

        await transport.drainPending();
        await Future<void>.delayed(Duration.zero);
        expect(received.single.timestamp, 12345);
      });

      test('timestamp parses from double via round()', () async {
        getter.respond = (_) => _ok(<Map<String, dynamic>>[
          <String, dynamic>{'uuid': 't2', 'type': 'direct_message', 'sender': 's', 'payload': 'p', 'timestamp': 100.4},
        ]);
        final List<RawInboundEvent> received = <RawInboundEvent>[];
        transport.events.listen(received.add);

        await transport.drainPending();
        await Future<void>.delayed(Duration.zero);
        expect(received.single.timestamp, 100);
      });
    });

    // ── PRD-CP-41 §B6 — dispose mid-flight ─────────────────────────────

    test('PRD-CP-41 B6: dispose mid-flight does not crash and stops emission', () async {
      // Configure the get callback to take measurable time, then
      // dispose while the GET is in flight. The call must complete
      // (returning 0 emitted because _disposed gates the emit loop).
      getter.delay = const Duration(milliseconds: 80);
      getter.respond = (_) => _ok(<Map<String, dynamic>>[
        <String, dynamic>{'uuid': 'mid1', 'type': 'direct_message', 'sender': 's', 'payload': 'p1'},
        <String, dynamic>{'uuid': 'mid2', 'type': 'direct_message', 'sender': 's', 'payload': 'p2'},
      ]);

      final List<RawInboundEvent> received = <RawInboundEvent>[];
      transport.events.listen(received.add);

      final Future<FetchDrainResult> drainFuture = transport.drainPending();
      // Yield, then dispose mid-flight.
      await Future<void>.delayed(const Duration(milliseconds: 20));
      await transport.dispose();

      // The drain future completes — either with 0 emitted (events
      // skipped because of _disposed) or with whatever it managed to
      // emit before close. The key invariant is that no exception
      // escapes and the stream is closed.
      final FetchDrainResult drain = await drainFuture;
      expect(drain.emitted, lessThanOrEqualTo(2));
      expect(received.length, lessThanOrEqualTo(2));
    });

    test('fetchSingle requests the per-uuid endpoint and maps a singular event', () async {
      getter.respond = (_) => HttpFetchGetResponse(
        statusCode: 200,
        body: jsonEncode(<String, dynamic>{
          'data': <String, dynamic>{
            'event': <String, dynamic>{
              'uuid': 'evt-42',
              'type': 'direct_message',
              'sender': 'addr-9',
              'payload': 'opaque',
              'timestamp': 1700,
            },
          },
        }),
      );

      final RawInboundEvent? event = await transport.fetchSingle('evt-42');
      expect(getter.calls, hasLength(1));
      expect(getter.calls.single.uri.pathSegments.last, 'evt-42');
      expect(event?.id, 'evt-42');
      expect(event?.name, 'direct_message');
      expect(event?.senderAddr, 'addr-9');
    });

    test('fetchSingle returns null after dispose', () async {
      await transport.dispose();
      expect(await transport.fetchSingle('evt-42'), isNull);
      expect(getter.calls, isEmpty);
    });

    // ── AM-2988 — the answer a chunk at a time ──────────────────────────

    group('AM-2988: a drain emits its answer a chunk at a time', () {
      List<Map<String, dynamic>> answer(int count) => <Map<String, dynamic>>[
        for (int i = 1; i <= count; i++) <String, dynamic>{'uuid': 'evt-$i', 'type': 'direct_message', 'sender': 's', 'payload': 'p$i'},
      ];

      /// Drains [drained] while a zero timer marks each turn of the event
      /// loop with how many events had been delivered by then. A turn is one
      /// task, so two marks apart are what one task delivered: what the pipe
      /// stored in it.
      Future<({int emitted, List<String> received, List<int> perTask})> drainMarked(HttpFetchInboundTransport drained) async {
        final List<String> received = <String>[];
        drained.events.listen((RawInboundEvent event) => received.add(event.id));
        final List<int> marks = <int>[0];
        bool draining = true;
        void mark() {
          marks.add(received.length);
          if (draining) {
            Timer.run(mark);
          }
        }

        Timer.run(mark);
        final FetchDrainResult drain = await drained.drainPending();
        draining = false;
        await Future<void>.delayed(Duration.zero);
        return (emitted: drain.emitted, received: received, perTask: <int>[for (int i = 1; i < marks.length; i++) marks[i] - marks[i - 1]]);
      }

      test('every event, in order, and no task delivers more than 16, the default chunk (kFetchEmitChunk)', () async {
        getter.respond = (_) => _ok(answer(40));

        final ({int emitted, List<String> received, List<int> perTask}) drained = await drainMarked(transport);

        expect(drained.emitted, 40);
        expect(drained.received, <String>[for (int i = 1; i <= 40; i++) 'evt-$i']);
        // 16 events store well inside a frame on the web's main-thread store
        // (0.7 to 1.5 ms each, PRD-279J's benchmark gate #1).
        expect(drained.perTask.reduce(math.max), lessThanOrEqualTo(16), reason: 'per task: ${drained.perTask}');
        expect(kFetchEmitChunk, 16);
      });

      test('the chunk is the config\'s emitChunk', () async {
        getter.respond = (_) => _ok(answer(10));
        final HttpFetchInboundTransport chunked = HttpFetchInboundTransport(
          config: HttpFetchInboundTransportConfig(endpoint: endpoint, get: getter.call, emitChunk: 4),
        );
        addTearDown(chunked.dispose);

        final ({int emitted, List<String> received, List<int> perTask}) drained = await drainMarked(chunked);

        expect(drained.emitted, 10);
        expect(drained.received, <String>[for (int i = 1; i <= 10; i++) 'evt-$i']);
        expect(drained.perTask.where((int delivered) => delivered > 0), <int>[4, 4, 2]);
      });

      test('the drain returns once every chunk is emitted: what is left to deliver is already queued, never a later chunk', () async {
        getter.respond = (_) => _ok(answer(40));
        final List<String> received = <String>[];
        transport.events.listen((RawInboundEvent event) => received.add(event.id));

        final FetchDrainResult drain = await transport.drainPending();
        // The pipe's start-time catch-up waits for the ingest of what the drain
        // emitted (`_awaitFetchIngest`). The last chunk's deliveries may still
        // be queued as microtasks when the drain returns, as the whole answer's
        // were before AM-2988; a chunk still to be emitted would come a turn
        // later, after that wait.
        await Future<void>.delayed(Duration.zero);

        expect(drain.emitted, 40);
        expect(received, <String>[for (int i = 1; i <= 40; i++) 'evt-$i']);
      });

      test('a dispose between two chunks stops the emission at the chunk', () async {
        getter.respond = (_) => _ok(answer(10));
        final HttpFetchInboundTransport chunked = HttpFetchInboundTransport(
          config: HttpFetchInboundTransportConfig(endpoint: endpoint, get: getter.call, emitChunk: 4),
        );
        final List<String> received = <String>[];
        chunked.events.listen((RawInboundEvent event) {
          received.add(event.id);
          if (received.length == 2) {
            unawaited(chunked.dispose());
          }
        });

        final FetchDrainResult drain = await chunked.drainPending();

        expect(drain.emitted, 4);
        expect(received, <String>['evt-1', 'evt-2', 'evt-3', 'evt-4']);
        // AM-3269 — the six events the GET already consumed from the server
        // and that nobody received are the point: this is NOT a done drain.
        expect(drain.outcome, FetchDrainOutcome.truncated);
        expect(drain.available, 10);
        expect(drain.isComplete, isFalse);
      });
    });

    // ── AM-3269 — a failed drain must not look like an empty queue ──────
    //
    // Five conditions used to answer the bare `0` a healthy, empty drain
    // answers: a non-2xx status, a timeout, a thrown request, an unreadable
    // body and a disposed transport. Each test below asserts the OUTCOME —
    // `expect(result.emitted, 0)` alone passes on the pre-fix code too.
    group('AM-3269: drain outcome', () {
      List<Map<String, dynamic>> entries(int count) => <Map<String, dynamic>>[
        for (int i = 1; i <= count; i++) <String, dynamic>{'uuid': 'evt-$i', 'type': 'direct_message', 'sender': 's', 'payload': 'p$i'},
      ];

      HttpFetchInboundTransport loggingTransport(List<String> lines) {
        final HttpFetchInboundTransport built = HttpFetchInboundTransport(
          config: HttpFetchInboundTransportConfig(
            endpoint: endpoint,
            get: getter.call,
            nowMs: () => 5555,
            onLog: (LogLevel level, String message) => lines.add(message),
          ),
        );
        addTearDown(built.dispose);
        return built;
      }

      test('T1: a non-2xx answer is httpError and carries the status', () async {
        getter.respond = (_) => const HttpFetchGetResponse(statusCode: 524, body: '');

        final FetchDrainResult result = await transport.drainPending();

        expect(result.outcome, FetchDrainOutcome.httpError);
        expect(result.statusCode, 524);
        expect(result.emitted, 0);
        expect(result.isComplete, isFalse);
      });

      test('T2: a status 0 (no HTTP response at all) is httpError, not empty', () async {
        getter.respond = (_) => const HttpFetchGetResponse(statusCode: 0, body: '');

        final FetchDrainResult result = await transport.drainPending();

        expect(result.outcome, FetchDrainOutcome.httpError);
        expect(result.statusCode, 0);
        expect(result.isComplete, isFalse);
      });

      test('T3: a timeout is timedOut, not an empty queue', () async {
        getter.delay = const Duration(milliseconds: 200);

        final FetchDrainResult result = await transport.drainPending(timeout: const Duration(milliseconds: 5));

        expect(result.outcome, FetchDrainOutcome.timedOut);
        expect(result.emitted, 0);
        expect(result.isComplete, isFalse);
        // A real wall-clock measure, not the config's frozen `nowMs` (which
        // the setUp pins at 5555): a drain that waited out a 5 ms timeout
        // cannot honestly report 0 ms. No exact value is asserted.
        expect(result.elapsedMs, greaterThan(0));
      });

      test('T4: a throwing get is transportError and names only the error TYPE', () async {
        getter.error = StateError('secret-token-in-url');

        final FetchDrainResult result = await transport.drainPending();

        expect(result.outcome, FetchDrainOutcome.transportError);
        expect(result.errorKind, 'StateError');
        // The thrown object's message can carry the request URL, and the
        // request carries auth: it must never ride into a metric context.
        expect(result.toMetricContext().values.join(' '), isNot(contains('secret-token-in-url')));
        expect(result.toString(), isNot(contains('secret-token-in-url')));
      });

      test('T5: malformed JSON is transportError, not empty', () async {
        getter.respond = (_) => const HttpFetchGetResponse(statusCode: 200, body: 'not json');

        final FetchDrainResult result = await transport.drainPending();

        expect(result.outcome, FetchDrainOutcome.transportError);
        expect(result.errorKind, 'notJson');
        expect(result.isComplete, isFalse);
      });

      test('T6: a non-object top level is transportError', () async {
        getter.respond = (_) => const HttpFetchGetResponse(statusCode: 200, body: '[1,2,3]');

        final FetchDrainResult result = await transport.drainPending();

        expect(result.outcome, FetchDrainOutcome.transportError);
        expect(result.errorKind, 'notObject');
      });

      test('T7: an empty events list is empty, and empty is a COMPLETE drain', () async {
        getter.respond = (_) => _ok(<Map<String, dynamic>>[]);

        final FetchDrainResult result = await transport.drainPending();

        expect(result.outcome, FetchDrainOutcome.empty);
        expect(result.available, 0);
        expect(result.isComplete, isTrue);
        // A well-formed empty answer carries no tag, so the dashboard can
        // tell it from the two `empty`-by-shape answers above.
        expect(result.errorKind, isNull);
      });

      test('T8: a populated answer is drained with available == emitted', () async {
        getter.respond = (_) => _ok(entries(3));
        transport.events.listen((RawInboundEvent _) {});

        final FetchDrainResult result = await transport.drainPending();
        await Future<void>.delayed(Duration.zero);

        expect(result.outcome, FetchDrainOutcome.drained);
        expect(result.emitted, 3);
        expect(result.available, 3);
        expect(result.skipped, 0);
        expect(result.isComplete, isTrue);
      });

      test('T9: entries the mapper rejects are counted as skipped and the drain still completes', () async {
        getter.respond = (_) => _ok(<Map<String, dynamic>>[
          <String, dynamic>{'uuid': 'good', 'type': 'direct_message', 'sender': 's', 'payload': 'p'},
          <String, dynamic>{'uuid': 'bad', 'type': 'direct_message', 'sender': 's' /* no payload */},
        ]);
        transport.events.listen((RawInboundEvent _) {});

        final FetchDrainResult result = await transport.drainPending();

        expect(result.outcome, FetchDrainOutcome.drained);
        expect(result.emitted, 1);
        expect(result.available, 1);
        expect(result.skipped, 1);
      });

      test('T10: a dispose mid-emission reports truncated with emitted < available', () async {
        // The real default chunk (kFetchEmitChunk == 16), not a config
        // override: a future change to the chunk size must not make this
        // vacuous.
        getter.respond = (_) => _ok(entries(40));
        final List<String> received = <String>[];
        transport.events.listen((RawInboundEvent event) {
          received.add(event.id);
          if (received.length == 2) unawaited(transport.dispose());
        });

        final FetchDrainResult result = await transport.drainPending();

        expect(result.outcome, FetchDrainOutcome.truncated);
        expect(result.emitted, kFetchEmitChunk);
        expect(result.available, 40);
        expect(result.emitted, lessThan(result.available));
        expect(result.isComplete, isFalse);
      });

      test('T11: after dispose, drainPending is notAttempted and does not call get', () async {
        await transport.dispose();

        final FetchDrainResult result = await transport.drainPending();

        expect(result.outcome, FetchDrainOutcome.notAttempted);
        expect(getter.calls, isEmpty);
        // Without this, an `isComplete` that also admitted `notAttempted`
        // passed every other test — and a drain that never ran would log
        // `fetch drain done` and report nothing. The invisible-failure class
        // this ticket exists to close.
        expect(result.isComplete, isFalse);
      });

      test('T12: the existing log strings are unchanged', () async {
        final List<String> lines = <String>[];
        final HttpFetchInboundTransport logged = loggingTransport(lines);

        getter.delay = const Duration(milliseconds: 200);
        await logged.drainPending(timeout: const Duration(milliseconds: 5));
        getter.delay = null;
        getter.respond = (_) => const HttpFetchGetResponse(statusCode: 524, body: '');
        await logged.drainPending();

        // The field capture in the ticket greps for these verbatim.
        expect(lines, contains('fetch failed: request timed out'));
        expect(lines, contains('fetch failed: non-2xx status 524'));
      });

      test('T13: a truncated drain does NOT log the completed-drain line', () async {
        final List<String> lines = <String>[];
        final HttpFetchInboundTransport logged = loggingTransport(lines);
        getter.respond = (_) => _ok(entries(40));
        final List<String> received = <String>[];
        logged.events.listen((RawInboundEvent event) {
          received.add(event.id);
          if (received.length == 2) unawaited(logged.dispose());
        });

        final FetchDrainResult result = await logged.drainPending();

        expect(result.outcome, FetchDrainOutcome.truncated);
        expect(lines.where((String l) => l.startsWith('fetch drained ')), isEmpty);
        expect(lines.where((String l) => l.contains('fetch drain TRUNCATED')), hasLength(1));
      });
    });
  });

  group('AM-5356 — a long queue comes in pages', () {
    final Uri endpoint = Uri.parse('https://example.test/api/v3/events');
    late _FakeGet getter;
    late List<String> handedOn;

    /// A mailbox of [count] events as the server pages it: `limit` events behind `after`.
    HttpFetchGetResponse page(int count, Uri uri) {
      final int from = int.parse(uri.queryParameters['after'] ?? '0');
      final int end = math.min(count, from + int.parse(uri.queryParameters['limit']!));
      return HttpFetchGetResponse(
        statusCode: 200,
        body: jsonEncode(<String, dynamic>{
          'data': <String, dynamic>{
            'events': <Map<String, dynamic>>[
              for (int i = from; i < end; i++) <String, dynamic>{'uuid': 'e$i', 'type': 'direct_message', 'sender': 's', 'payload': 'p'},
            ],
            if (end < count) 'next': '$end',
          },
        }),
      );
    }

    HttpFetchInboundTransport open({Duration timeout = const Duration(seconds: 10)}) {
      final HttpFetchInboundTransport transport = HttpFetchInboundTransport(
        config: HttpFetchInboundTransportConfig(endpoint: endpoint, get: getter.call, timeout: timeout),
      );
      handedOn = <String>[];
      transport.events.listen((RawInboundEvent event) => handedOn.add(event.id));
      addTearDown(transport.dispose);
      return transport;
    }

    List<String> ids(int count) => <String>[for (int i = 0; i < count; i++) 'e$i'];
    List<Map<String, String>> asked() => <Map<String, String>>[for (final call in getter.calls) call.uri.queryParameters];

    setUp(() => getter = _FakeGet());

    test('every event once and in order; quick pages grow up to the largest', () async {
      getter.respond = (int i) => page(1200, getter.calls[i].uri);
      final FetchDrainResult result = await open().drainPending();
      await pumpEventQueue();

      expect(result.outcome, FetchDrainOutcome.drained);
      expect(result.emitted, 1200);
      expect(handedOn, ids(1200));
      expect(asked(), <Map<String, String>>[
        <String, String>{'limit': '50'},
        <String, String>{'limit': '100', 'after': '50'},
        <String, String>{'limit': '200', 'after': '150'},
        <String, String>{'limit': '400', 'after': '350'},
        <String, String>{'limit': '400', 'after': '750'},
        <String, String>{'limit': '400', 'after': '1150'},
      ]);
    });

    test('a server that does not know pages is asked once', () async {
      getter.respond = (_) => page(300, Uri.parse('?limit=1000'));

      expect((await open().drainPending()).emitted, 300);
      expect(getter.calls, hasLength(1));
    });

    test('the first page is handed on while the next one is on its way, and each page has the whole time limit', () async {
      final List<Completer<void>> lines = <Completer<void>>[Completer<void>(), Completer<void>()];
      final HttpFetchInboundTransport transport = HttpFetchInboundTransport(
        config: HttpFetchInboundTransportConfig(
          endpoint: endpoint,
          timeout: const Duration(milliseconds: 1500),
          get: ({required Uri uri, required Map<String, String> headers, required Duration timeout}) async {
            final int index = getter.calls.length;
            getter.calls.add((uri: uri, headers: headers, timeout: timeout));
            await lines[index].future;
            return page(100, uri);
          },
        ),
      );
      handedOn = <String>[];
      transport.events.listen((RawInboundEvent event) => handedOn.add(event.id));
      addTearDown(transport.dispose);

      final Future<FetchDrainResult> drained = transport.drainPending();
      // Longer than a quick page: the line is slow, so the pages stay small.
      await Future<void>.delayed(const Duration(milliseconds: 1100));
      lines[0].complete();
      await Future<void>.delayed(const Duration(milliseconds: 1100));
      expect(handedOn, ids(50));
      lines[1].complete();

      expect((await drained).outcome, FetchDrainOutcome.drained);
      await pumpEventQueue();
      expect(handedOn, ids(100));
      expect(asked().map((Map<String, String> query) => query['limit']), <String>['50', '50']);
    });

    test('a page that fails ends the drain with what came before it, and the next drain starts at the front', () async {
      getter.respond = (int i) => i == 1 ? const HttpFetchGetResponse(statusCode: 524, body: '') : page(120, getter.calls[i].uri);
      final HttpFetchInboundTransport transport = open();

      final FetchDrainResult result = await transport.drainPending();
      expect(result.outcome, FetchDrainOutcome.httpError);
      expect(result.statusCode, 524);
      expect(result.isComplete, isFalse);
      expect(result.emitted, 50);

      expect((await transport.drainPending()).isComplete, isTrue);
      await pumpEventQueue();
      expect(asked()[2], <String, String>{'limit': '50'});
      expect(handedOn.toSet(), ids(120).toSet());
    });

    test('the time limit is for all pages together: a page gets what is left, and what came is handed on', () async {
      // Far more than the pages need: a machine that stalls does not come near it. The second page says itself that its time is up.
      const Duration limit = Duration(minutes: 1);
      final HttpFetchInboundTransport transport = HttpFetchInboundTransport(
        config: HttpFetchInboundTransportConfig(
          endpoint: endpoint,
          timeout: limit * 2,
          get: ({required Uri uri, required Map<String, String> headers, required Duration timeout}) async {
            getter.calls.add((uri: uri, headers: headers, timeout: timeout));
            if (getter.calls.length > 1) throw TimeoutException(null, timeout);
            await Future<void>.delayed(const Duration(milliseconds: 300));
            return page(1000, uri);
          },
        ),
      );
      handedOn = <String>[];
      transport.events.listen((RawInboundEvent event) => handedOn.add(event.id));
      addTearDown(transport.dispose);

      final FetchDrainResult result = await transport.drainPending(timeout: limit);
      await pumpEventQueue();
      expect(result.outcome, FetchDrainOutcome.timedOut);
      expect(result.errorKind, 'overallLimit');
      expect(result.isComplete, isFalse);
      expect(result.emitted, 50);
      expect(handedOn, ids(50));
      expect(getter.calls, hasLength(2));
      expect(getter.calls[1].timeout, lessThan(limit - const Duration(milliseconds: 299)));
    });

    test('a page that fails by its own limit is no end by the overall one, however late that is seen', () async {
      final HttpFetchInboundTransport transport = HttpFetchInboundTransport(
        config: HttpFetchInboundTransportConfig(
          endpoint: endpoint,
          timeout: const Duration(milliseconds: 100),
          get: ({required Uri uri, required Map<String, String> headers, required Duration timeout}) async {
            getter.calls.add((uri: uri, headers: headers, timeout: timeout));
            return getter.calls.length == 1 ? page(1000, uri) : Completer<HttpFetchGetResponse>().future;
          },
        ),
      );
      addTearDown(transport.dispose);
      int seen = 0;
      transport.events.listen((_) {
        final Stopwatch busy = Stopwatch()..start();
        while (++seen == 40 && busy.elapsedMilliseconds < 600) {}
      });

      final FetchDrainResult result = await transport.drainPending(timeout: const Duration(milliseconds: 500));
      expect(result.outcome, FetchDrainOutcome.timedOut);
      expect(result.errorKind, isNull);
    });

    test('no page is asked for once the time is over, and the ones that are there are handed on', () async {
      getter.respond = (int i) => page(1000, getter.calls[i].uri);
      final HttpFetchInboundTransport transport = open();
      transport.events.listen((RawInboundEvent event) {
        final Stopwatch busy = Stopwatch()..start();
        while (event.id == 'e10' && busy.elapsedMilliseconds < 400) {}
      });

      final FetchDrainResult result = await transport.drainPending(timeout: const Duration(milliseconds: 300));
      await pumpEventQueue();
      expect(result.errorKind, 'overallLimit');
      expect(handedOn, ids(150));
      expect(getter.calls, hasLength(2));
    });

    for (final List<String> places in <List<String>>[
      <String>['A', 'A'],
      <String>['A', 'B', 'A'],
    ]) {
      test('a place that comes again ends the drain, and it is not complete: ${places.join(', ')}', () async {
        getter.respond = (int i) => HttpFetchGetResponse(
          statusCode: 200,
          body: jsonEncode(<String, dynamic>{
            'data': <String, dynamic>{
              'events': <Map<String, dynamic>>[
                <String, dynamic>{'uuid': 'e$i', 'type': 'direct_message', 'sender': 's', 'payload': 'p'},
              ],
              // Goes round only a few times, so that without the guard the test is red and doesn't hang.
              if (i < 12) 'next': places[i % (places.length - 1)],
            },
          }),
        );
        final FetchDrainResult result = await open().drainPending();
        await pumpEventQueue();

        expect(getter.calls, hasLength(places.length));
        expect(handedOn, ids(places.length));
        expect(result.outcome, FetchDrainOutcome.transportError);
        expect(result.errorKind, 'repeatedPlace');
        expect(result.emitted, places.length);
      });
    }
  });
}
