import 'dart:async';
import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// `InboundPipe.haltForSuspend` — a pass stops at the next event boundary.
///
/// Before it, a suspend only stopped the transports: a pass already running
/// decoded the rest of its batch after the pause edge. On iOS every decode is a
/// Signal key store read and commit in an App Group file, and builds 636–650
/// were SIGKILLed (`0xdead10cc`) in exactly that window. Halting must not lose
/// anything: the rows it leaves are re-delivered by the next start.
void main() {
  late InMemoryEventStore store;
  late MockInboundTransport transport;
  late Dispatcher dispatcher;
  late _GatedCodec codec;
  late InboundPipe pipe;
  late List<String> received;

  setUp(() {
    store = InMemoryEventStore();
    transport = MockInboundTransport();
    dispatcher = Dispatcher();
    codec = _GatedCodec();
    final CodecRegistry codecs = CodecRegistry()..register(TestEventTypes.directMessage, codec);
    pipe = InboundPipe(
      transport: transport,
      store: store,
      codecs: codecs,
      dispatcher: dispatcher,
      ackOutbound: OutboundPipe(
        store: store,
        transport: MockOutboundTransport(),
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
      ),
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
    );
    received = <String>[];
    dispatcher.subscribe(EventChannel.message).listen((Envelope envelope) => received.add(envelope.id));
  });

  tearDown(() {
    codec.releaseAll();
    pipe.dispose();
    transport.dispose();
  });

  Future<void> emitThree() async {
    for (final String id in <String>['e1', 'e2', 'e3']) {
      transport.emit(RawInboundEvent(id: id, name: 'direct_message', data: '{"text":"$id"}', senderAddr: 's1', timestamp: 1000));
    }
    await Future<void>.delayed(const Duration(milliseconds: 50));
  }

  // Arrival itself starts a pass, so each test parks the codec BEFORE the
  // events land: the pass the pipe runs on its own is the one being halted.

  test('a halt mid-batch lets the event being decoded finish and decodes no other', () async {
    await pipe.start(processInterval: const Duration(hours: 1));
    codec.gated = true;
    await emitThree();
    await codec.entered.future;

    pipe.haltForSuspend();
    final Future<bool> drained = pipe.drainForSuspend(timeout: const Duration(seconds: 5));
    codec.releaseAll();

    expect(await drained, isTrue);
    expect(await pipe.processQueue(), 0, reason: 'a pass after the halt claims nothing');
    await Future<void>.delayed(const Duration(milliseconds: 50));

    expect(codec.decoded, <String>['e1'], reason: 'e2 and e3 must not be decrypted after the pause edge');
    expect(received, <String>['e1']);

    // The rows the pass claimed and never started are back to `pending` at
    // once, with no retry charged — not left `processing` for a requeue that
    // counts against `requeueInFlight`'s cap.
    final Map<String, InboundEntry> rows = <String, InboundEntry>{for (final InboundEntry e in store.inbound) e.eventId: e};
    expect(rows['e2']!.status, InboundEntryStatus.pending);
    expect(rows['e3']!.status, InboundEntryStatus.pending);
    expect(rows['e2']!.attempts, 0);
  });

  test('a pass started while halted claims nothing', () async {
    await pipe.start(processInterval: const Duration(hours: 1));
    pipe.haltForSuspend();
    await emitThree();

    expect(await pipe.processQueue(), 0);

    expect(codec.decoded, isEmpty);
    expect(store.inbound.where((InboundEntry entry) => entry.status == InboundEntryStatus.pending), hasLength(3));
  });

  test('nothing is lost: start re-delivers every row the halt left behind', () async {
    await pipe.start(processInterval: const Duration(hours: 1));
    codec.gated = true;
    await emitThree();
    await codec.entered.future;
    pipe.haltForSuspend();
    codec.releaseAll();
    await pipe.drainForSuspend(timeout: const Duration(seconds: 5));

    pipe.stop();
    codec.gated = false;
    await pipe.start(processInterval: const Duration(hours: 1));
    expect(pipe.isHaltedForSuspend, isFalse, reason: 'start ends the halt');
    await pipe.processQueue();
    await waitUntil(() => received.contains('e1') && received.contains('e2') && received.contains('e3'));

    // e1 may arrive twice: its durable row stays `processing` until the app
    // confirms its commit, which no handler does here, so `requeueInFlight`
    // re-delivers it — the existing at-least-once contract, not the halt's.
    expect(received.toSet(), <String>{'e1', 'e2', 'e3'});
    expect(codec.decoded.where((String id) => id == 'e2'), hasLength(1));
    expect(codec.decoded.where((String id) => id == 'e3'), hasLength(1));
  });

  test('without a halt the whole batch is decoded, as before', () async {
    await pipe.start(processInterval: const Duration(hours: 1));
    await emitThree();

    await pipe.processQueue();
    await Future<void>.delayed(const Duration(milliseconds: 20));

    expect(codec.decoded, <String>['e1', 'e2', 'e3']);
  });

  test('CommPipe.quiesceForSuspend halts only when asked and only with the transports stopping', () async {
    CommPipe build() => CommPipe(
      store: InMemoryEventStore(),
      transports: TransportBundle(inbound: MockInboundTransport(), outbound: MockOutboundTransport()),
      registry: kTestEventTypeRegistry,
    );
    final CommPipe halting = build();
    final CommPipe keepingCall = build();
    final CommPipe defaults = build();
    addTearDown(() {
      halting.dispose();
      keepingCall.dispose();
      defaults.dispose();
    });

    await halting.quiesceForSuspend(haltInboundPass: true);
    await keepingCall.quiesceForSuspend(stopTransports: false, haltInboundPass: true);
    await defaults.quiesceForSuspend();

    expect(halting.debugInboundHaltedForSuspend, isTrue);
    expect(keepingCall.debugInboundHaltedForSuspend, isFalse, reason: 'a live call needs its inbound signalling');
    expect(defaults.debugInboundHaltedForSuspend, isFalse, reason: 'off unless the host opts in');
  });
}

/// Decodes JSON, optionally parking each decode until released.
class _GatedCodec implements EventCodec {
  bool gated = false;
  final List<String> decoded = <String>[];
  Completer<void> entered = Completer<void>();
  Completer<void> _release = Completer<void>();

  void releaseAll() {
    if (!_release.isCompleted) _release.complete();
  }

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => jsonEncode(payload);

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    final Map<String, dynamic> payload = jsonDecode(encodedPayload) as Map<String, dynamic>;
    decoded.add(payload['text'] as String);
    if (gated) {
      if (!entered.isCompleted) entered.complete();
      await _release.future;
    }
    return payload;
  }
}
