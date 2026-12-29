import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// What is sent between a fetch and the moment the channel delivers. The server gives what waits when it is ASKED, and a text sent while the
/// channel isn't signed in stays there.
void main() {
  late _Line line;
  late _Mailbox mailbox;
  late List<String> shown;

  void withPipe(void Function(FakeAsync async, InboundPipe pipe) check) => fakeAsync((FakeAsync async) {
    line = _Line();
    mailbox = _Mailbox();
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
      check(async, pipe);
    } finally {
      pipe.dispose();
      line.dispose();
      unawaited(mailbox.dispose());
      unawaited(screen.cancel());
      async.elapse(const Duration(seconds: 30));
    }
  });

  void send(String id) => line.isSignedIn ? line.emit(_text(id)) : mailbox.waiting.add(_text(id));

  void signedIn() {
    line.isSignedIn = true;
    if (!line.first.isCompleted) line.first.complete();
    line.emit(const RawInboundEvent(id: 'ok', name: 'pusher:subscription_succeeded', data: '{}', senderAddr: 'server', timestamp: 1));
  }

  /// Signed in at once, both fetches of the start over.
  void started(FakeAsync async, InboundPipe pipe) {
    unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
    async.elapse(const Duration(milliseconds: 100));
    signedIn();
    async.elapse(const Duration(seconds: 12));
    expect(line.isConnected, isTrue);
  }

  void dropped() {
    line.isSignedIn = false;
    line.emitConnectionEvent(InboundTransportConnectionState.connecting);
  }

  void back() => line.emitConnectionEvent(InboundTransportConnectionState.connected);

  /// Ten minutes in which nothing else happens.
  void quiet(FakeAsync async) {
    async.elapse(const Duration(minutes: 10));
    printOnFailure('asked ${mailbox.asked} times, still at the server: ${mailbox.waiting.length}');
    expect(shown, contains('gap'));
  }

  /// The connection goes and is back, signed in after [signIn].
  void reconnects(FakeAsync async, {Duration signIn = const Duration(milliseconds: 500)}) {
    dropped();
    async.elapse(const Duration(seconds: 1));
    back();
    async.elapse(signIn);
    signedIn();
    async.elapse(const Duration(seconds: 12));
  }

  group('a text sent while the channel signs in arrives', () {
    for (final int seconds in <int>[3, 7, 24]) {
      test('after a reconnect, when that takes $seconds s', () {
        withPipe((FakeAsync async, InboundPipe pipe) {
          started(async, pipe);
          dropped();
          async.elapse(const Duration(seconds: 1));
          back();
          async.elapse(Duration(seconds: seconds - 1));
          send('gap');
          async.elapse(const Duration(seconds: 1));
          signedIn();
          quiet(async);
        });
      });

      test('after a start, when that takes $seconds s', () {
        withPipe((FakeAsync async, InboundPipe pipe) {
          unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
          async.elapse(Duration(seconds: seconds - 1));
          send('gap');
          async.elapse(const Duration(seconds: 1));
          signedIn();
          quiet(async);
        });
      });

      test('after the host replaced the connection and fetched twice, when that takes $seconds s', () {
        withPipe((FakeAsync async, InboundPipe pipe) {
          started(async, pipe);
          line.isSignedIn = false;
          unawaited(pipe.forceRealtimeReconnect().then((_) => pipe.drainPending()).then((_) => pipe.drainPending()));
          async.elapse(Duration(seconds: seconds - 1));
          send('gap');
          async.elapse(const Duration(seconds: 1));
          signedIn();
          quiet(async);
        });
      });
    }

    test('after a start without a connection, when one comes later', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        line.connectError = StateError('no route');
        unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
        async.elapse(const Duration(seconds: 20));
        line.setConnected(true);
        back();
        async.elapse(const Duration(seconds: 1));
        send('gap');
        async.elapse(const Duration(seconds: 1));
        signedIn();
        quiet(async);
      });
    });

    test('although a frame of the connection before comes in between', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        started(async, pipe);
        dropped();
        async.elapse(const Duration(seconds: 1));
        back();
        async.elapse(const Duration(milliseconds: 500));
        line.emit(_text('old'));
        async.elapse(const Duration(milliseconds: 500));
        send('gap');
        async.elapse(const Duration(seconds: 1));
        signedIn();
        quiet(async);
        expect(mailbox.asked, 4);
        line.emit(_text('live'));
        async.elapse(const Duration(minutes: 10));
        expect(mailbox.asked, 4);
      });
    });

    test('although an older fetch still runs and the channel never delivers', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        started(async, pipe);
        mailbox.answerAfter = const Duration(seconds: 9);
        unawaited(pipe.drainPending());
        async.elapse(const Duration(milliseconds: 500));
        dropped();
        back();
        send('gap');
        quiet(async);
      });
    });

    test('although an older fetch still runs, and that one is followed once only', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        started(async, pipe);
        mailbox.answerAfter = const Duration(seconds: 9);
        unawaited(pipe.drainPending());
        async.elapse(const Duration(milliseconds: 500));
        final int before = mailbox.asked;
        dropped();
        back();
        // The wait for the channel runs out, and it is signed in after that: both ask while the older one runs.
        async.elapse(const Duration(seconds: 6));
        send('gap');
        signedIn();
        async.elapse(const Duration(seconds: 1));
        expect(mailbox.asked, before);
        quiet(async);
        expect(mailbox.asked, before + 1);
      });
    });
  });

  group('requests', () {
    test('two for a start, one for a reconnect', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        started(async, pipe);
        expect(mailbox.asked, 2);
        reconnects(async);
        expect(mailbox.asked, 3);
        reconnects(async, signIn: const Duration(milliseconds: 4900));
        expect(mailbox.asked, 4);
        async.elapse(const Duration(minutes: 10));
        expect(mailbox.asked, 4);
      });
    });

    test('one for a reconnect that the tick sees too', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        started(async, pipe);
        line.setConnected(false);
        line.emitConnectionEvent(InboundTransportConnectionState.disconnected);
        async.elapse(const Duration(seconds: 1));
        line.setConnected(true);
        back();
        async.elapse(const Duration(milliseconds: 500));
        signedIn();
        async.elapse(const Duration(minutes: 10));
        expect(mailbox.asked, 3);
      });
    });

    test('one more for a sign-in that takes longer than the wait for it', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        started(async, pipe);
        reconnects(async, signIn: const Duration(seconds: 7));
        expect(mailbox.asked, 4);
        line.emit(_text('live'));
        async.elapse(const Duration(minutes: 10));
        expect(mailbox.asked, 4);
      });
    });

    test('one that was due before a stop does not come on top of those of the next start', () {
      withPipe((FakeAsync async, InboundPipe pipe) {
        started(async, pipe);
        mailbox.answerAfter = const Duration(seconds: 4);
        unawaited(pipe.drainPending());
        async.elapse(const Duration(milliseconds: 500));
        dropped();
        back();
        async.elapse(const Duration(milliseconds: 100));
        signedIn();
        async.elapse(const Duration(milliseconds: 100));
        final int before = mailbox.asked;
        pipe.stop();
        unawaited(pipe.start(processInterval: const Duration(milliseconds: 200)));
        async.elapse(const Duration(minutes: 1));
        // The first of the two joins the one that still runs.
        expect(mailbox.asked, before + 1);
      });
    });
  });
}

RawInboundEvent _text(String id) => RawInboundEvent(id: id, name: 'direct_message', data: '{}', senderAddr: 'peer', timestamp: 2);

class _Line extends MockInboundTransport {
  bool isSignedIn = false;
  Object? connectError;
  final Completer<void> first = Completer<void>();

  @override
  Future<void> connect() async {
    final Object? error = connectError;
    if (error != null) throw error;
    await super.connect();
  }

  /// A new connection, without its channel at first.
  @override
  Future<void> rebuild({bool keepBackoff = false}) async {
    emitConnectionEvent(InboundTransportConnectionState.connecting);
    await Future<void>.delayed(const Duration(milliseconds: 300));
    emitConnectionEvent(InboundTransportConnectionState.connected);
  }

  /// As the Pusher transport: done when the channel is signed in, or an error after [timeout].
  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) => first.future.timeout(timeout);
}

class _Mailbox implements FetchInboundTransport {
  final StreamController<RawInboundEvent> _events = StreamController<RawInboundEvent>.broadcast();
  final List<RawInboundEvent> waiting = <RawInboundEvent>[];
  int asked = 0;
  Duration answerAfter = const Duration(milliseconds: 50);

  @override
  Stream<RawInboundEvent> get events => _events.stream;

  @override
  Future<FetchDrainResult> drainPending({Duration timeout = const Duration(seconds: 10)}) async {
    asked++;
    final List<RawInboundEvent> answer = List<RawInboundEvent>.of(waiting);
    waiting.clear();
    await Future<void>.delayed(answerAfter);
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
