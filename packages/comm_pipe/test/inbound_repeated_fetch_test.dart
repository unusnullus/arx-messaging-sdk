import 'dart:async';
import 'dart:math';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-5699 — a fetch that failed is repeated by itself: twice at most, not at the same second everywhere, and only when that can help.
void main() {
  const FetchDrainResult noAnswer = FetchDrainResult(outcome: FetchDrainOutcome.timedOut);
  FetchDrainResult status(int code) => FetchDrainResult(outcome: FetchDrainOutcome.httpError, statusCode: code);
  FetchDrainResult broken(String kind) => FetchDrainResult(outcome: FetchDrainOutcome.transportError, errorKind: kind);

  late MockInboundTransport line;
  late _Mailbox mailbox;
  late List<String> shown;

  /// Runs [check] on a pipe that is signed in, with both fetches of its start over.
  void withPipe(void Function(FakeAsync async, InboundPipe pipe) check) => fakeAsync((FakeAsync async) {
    line = MockInboundTransport();
    mailbox = _Mailbox(() => async.elapsed);
    shown = <String>[];
    final CodecRegistry codecs = CodecRegistry();
    final Dispatcher dispatcher = Dispatcher();
    final StreamSubscription<Envelope> screen = dispatcher.subscribe(EventChannel.message).listen((Envelope e) => shown.add(e.id));
    final InboundPipe pipe = InboundPipe(
      transport: line,
      fetchTransport: mailbox,
      store: InMemoryEventStore(),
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
      unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
      async.elapse(const Duration(seconds: 1));
      expect(mailbox.asked, hasLength(2));
      mailbox.asked.clear();
      check(async, pipe);
    } finally {
      pipe.dispose();
      line.dispose();
      unawaited(mailbox.dispose());
      unawaited(screen.cancel());
      async.elapse(const Duration(minutes: 1));
    }
  });

  /// The connection goes and comes back, and its channel delivers at once.
  void reconnects(FakeAsync async) {
    line.emitConnectionEvent(InboundTransportConnectionState.connecting);
    line.emitConnectionEvent(InboundTransportConnectionState.connected);
    async.elapse(const Duration(milliseconds: 100));
    line.emit(const RawInboundEvent(id: 'ok', name: 'pusher:subscription_succeeded', data: '{}', senderAddr: 'server', timestamp: 1));
    async.elapse(const Duration(milliseconds: 100));
  }

  /// Seconds between the requests.
  List<double> waits() => <double>[
    for (int i = 1; i < mailbox.asked.length; i++) (mailbox.asked[i] - mailbox.asked[i - 1]).inMilliseconds / 1000,
  ];

  for (final (String name, FetchDrainResult failure) in <(String, FetchDrainResult)>[
    ('no answer in time', noAnswer),
    ('no answer at all', status(0)),
    ('a broken line', broken('SocketException')),
    ('a server in trouble', status(503)),
    ('a gateway that gave up', status(524)),
  ]) {
    test('$name: asked again after about 2 s, and what waited is there', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        mailbox
          ..waiting.add(_text('missed'))
          ..failures.add(failure);
        reconnects(async);
        async.elapse(const Duration(minutes: 10));
        expect(shown, <String>['missed']);
        expect(waits(), <Matcher>[inInclusiveRange(1, 3)]);
      });
    });
  }

  test('no answer three times: two repeats, after about 2 s and 10 s, and no more', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      mailbox.failures.addAll(List<FetchDrainResult>.filled(20, noAnswer));
      reconnects(async);
      async.elapse(const Duration(hours: 1));
      expect(waits(), <Matcher>[inInclusiveRange(1, 3), inInclusiveRange(5, 15)]);
    });
  });

  for (final (String name, FetchDrainResult failure) in <(String, FetchDrainResult)>[
    ('401', status(401)),
    ('403', status(403)),
    ('404', status(404)),
    ('429', status(429)),
    ('an answer that is no JSON', broken('notJson')),
    ('an answer that is no object', broken('notObject')),
    ('a place that comes again', broken('repeatedPlace')),
    ('a closed pipe', const FetchDrainResult(outcome: FetchDrainOutcome.truncated)),
  ]) {
    test('$name: not asked again', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        mailbox.failures.add(failure);
        reconnects(async);
        async.elapse(const Duration(hours: 1));
        expect(mailbox.asked, hasLength(1));
      });
    });
  }

  test('a fetch asked for meanwhile takes the place of the repeat, and has its own two', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      mailbox.failures.add(noAnswer);
      reconnects(async);
      async.elapse(const Duration(milliseconds: 500));
      unawaited(pipe.drainPending());
      async.elapse(const Duration(minutes: 10));
      expect(mailbox.asked, hasLength(2), reason: 'that one was answered');

      mailbox.asked.clear();
      mailbox.failures.addAll(<FetchDrainResult>[noAnswer, noAnswer, noAnswer, noAnswer, noAnswer]);
      reconnects(async);
      async.elapse(const Duration(seconds: 4));
      expect(mailbox.asked, hasLength(2));
      unawaited(pipe.drainPending());
      async.elapse(const Duration(minutes: 10));
      expect(mailbox.asked, hasLength(5));
    });
  });

  test('what is left when the time of a caller is over is fetched at once, and not repeated besides', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      mailbox.failures.add(const FetchDrainResult(outcome: FetchDrainOutcome.timedOut, emitted: 50, errorKind: 'overallLimit'));
      unawaited(pipe.drainPending());
      async.elapse(const Duration(minutes: 10));
      expect(waits(), <double>[0]);
    });
  });

  test('after a change of the network, when the fetches of the host fail too', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      mailbox
        ..waiting.add(_text('missed'))
        ..failures.addAll(<FetchDrainResult>[noAnswer, noAnswer, noAnswer]);
      unawaited(pipe.forceRealtimeReconnect().then((_) => pipe.drainPending()).then((_) => pipe.drainPending()));
      async.elapse(const Duration(milliseconds: 500));
      expect(shown, isEmpty);
      async.elapse(const Duration(seconds: 20));
      expect(shown, <String>['missed']);
    });
  });

  test('a stop ends it, also for the next start', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      final int timers = async.nonPeriodicTimerCount;
      mailbox.failures.add(noAnswer);
      reconnects(async);
      async.elapse(const Duration(milliseconds: 500));
      expect(async.nonPeriodicTimerCount, timers + 1);
      pipe.stop();
      expect(async.nonPeriodicTimerCount, lessThanOrEqualTo(timers));
      async.elapse(const Duration(minutes: 1));
      expect(mailbox.asked, hasLength(1));

      mailbox.failures.add(noAnswer);
      reconnects(async);
      unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
      async.elapse(const Duration(minutes: 1));
      expect(mailbox.asked, hasLength(3), reason: 'the first of a start failed, and the second comes in any case');
    });
  });

  test('without a connection nobody is asked: its return asks', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      mailbox.failures.add(noAnswer);
      reconnects(async);
      line.emitConnectionEvent(InboundTransportConnectionState.connecting);
      async.elapse(const Duration(minutes: 1));
      expect(mailbox.asked, hasLength(1));
      reconnects(async);
      expect(mailbox.asked, hasLength(2));
    });
  });

  test('nor when the fetch fails only after the connection is gone', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      mailbox
        ..failures.add(noAnswer)
        ..takes = const Duration(seconds: 2);
      reconnects(async);
      line.emitConnectionEvent(InboundTransportConnectionState.connecting);
      async.elapse(const Duration(minutes: 1));
      expect(mailbox.asked, hasLength(1));
    });
  });

  test('a connection that is back before the repeat is due asks once, not twice', () {
    withPipe((FakeAsync async, InboundPipe pipe) {
      mailbox.failures.add(noAnswer);
      reconnects(async);
      line.emitConnectionEvent(InboundTransportConnectionState.connecting);
      line.emitConnectionEvent(InboundTransportConnectionState.connected);
      async.elapse(const Duration(seconds: 4));
      expect(mailbox.asked, hasLength(1), reason: 'the channel is not there yet');
      line.emit(const RawInboundEvent(id: 'ok2', name: 'pusher:subscription_succeeded', data: '{}', senderAddr: 'server', timestamp: 1));
      async.elapse(const Duration(minutes: 10));
      expect(mailbox.asked, hasLength(2));
    });
  });

  test('many that failed at the same moment do not come back at the same moment', () {
    final List<double> first = <double>[], second = <double>[];
    for (int i = 0; i < 200; i++) {
      withPipe((FakeAsync async, InboundPipe pipe) {
        mailbox.failures.addAll(<FetchDrainResult>[status(503), status(503), status(503)]);
        reconnects(async);
        async.elapse(const Duration(minutes: 1));
        first.add(waits()[0]);
        second.add(waits()[0] + waits()[1]);
      });
    }
    int most(List<double> times) {
      final Map<int, int> perSecond = <int, int>{};
      for (final double time in times) {
        perSecond.update(time.floor(), (int n) => n + 1, ifAbsent: () => 1);
      }
      return perSecond.values.reduce(max);
    }

    expect(most(first), lessThan(140), reason: 'spread over two seconds');
    expect(most(second), lessThan(50), reason: 'spread over ten');
  });
}

RawInboundEvent _text(String id) => RawInboundEvent(id: id, name: 'direct_message', data: '{}', senderAddr: 'peer', timestamp: 2);

class _Mailbox implements FetchInboundTransport {
  _Mailbox(this._now);

  final Duration Function() _now;
  final StreamController<RawInboundEvent> _events = StreamController<RawInboundEvent>.broadcast();
  final List<RawInboundEvent> waiting = <RawInboundEvent>[];

  /// The answers to the next requests; after them it works.
  final List<FetchDrainResult> failures = <FetchDrainResult>[];
  final List<Duration> asked = <Duration>[];
  Duration takes = Duration.zero;

  @override
  Stream<RawInboundEvent> get events => _events.stream;

  @override
  Future<FetchDrainResult> drainPending({Duration timeout = const Duration(seconds: 10)}) async {
    asked.add(_now());
    if (takes > Duration.zero) await Future<void>.delayed(takes);
    if (failures.isNotEmpty) return failures.removeAt(0);
    final List<RawInboundEvent> answer = List<RawInboundEvent>.of(waiting);
    waiting.clear();
    answer.forEach(_events.add);
    return FetchDrainResult(
      outcome: answer.isEmpty ? FetchDrainOutcome.empty : FetchDrainOutcome.drained,
      emitted: answer.length,
      available: answer.length,
    );
  }

  @override
  Future<void> dispose() => _events.close();
}
