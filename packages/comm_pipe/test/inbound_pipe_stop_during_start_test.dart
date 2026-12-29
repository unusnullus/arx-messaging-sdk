import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// Each start waits here for the gate of its turn, if there is one.
class _Store extends InMemoryEventStore {
  final List<Completer<void>> gates = <Completer<void>>[];
  int _turn = 0;

  @override
  Future<int> requeueInFlight() async {
    if (_turn < gates.length) await gates[_turn++].future;
    return super.requeueInFlight();
  }
}

class _Transport extends MockInboundTransport {
  int listeners = 0;
  int connects = 0;
  Completer<void>? connecting;

  Stream<T> _counted<T>(Stream<T> stream) => Stream<T>.multi((MultiStreamController<T> to) {
    listeners++;
    final StreamSubscription<T> from = stream.listen(to.add);
    to.onCancel = () {
      listeners--;
      return from.cancel();
    };
  }, isBroadcast: true);

  @override
  late final Stream<RawInboundEvent> events = _counted(super.events);

  @override
  late final Stream<void> liveness = _counted(super.liveness);

  @override
  late final Stream<InboundTransportConnectionState> connectionEvents = _counted(super.connectionEvents);

  @override
  Future<void> connect() async {
    connects++;
    final int before = disconnects;
    await connecting?.future;
    if (before != disconnects) return;
    await super.connect();
    emitConnectionEvent(InboundTransportConnectionState.connected);
  }
}

void main() {
  late _Store store;
  late _Transport transport;
  late MockFetchInboundTransport fetch;
  late CommPipe pipe;
  late List<Timer> timers;

  /// What listens and what ticks now.
  (int, int) running() => (transport.listeners, timers.where((Timer timer) => timer.isActive).length);

  /// Runs [check] on a pipe that ran once and is stopped, with what was [running] while it ran and after its stop.
  Future<void> withPipe(Future<void> Function((int, int) started, (int, int) stopped) check) => runZoned(
    () async {
      timers = <Timer>[];
      store = _Store();
      transport = _Transport();
      fetch = MockFetchInboundTransport();
      pipe = CommPipe(
        config: CommPipeConfig(
          processInterval: const Duration(milliseconds: 20),
          heartbeatEnabled: true,
          heartbeatSelfAddrProvider: () => 'me',
        ),
        store: store,
        transports: TransportBundle(inbound: transport, outbound: MockOutboundTransport(), fetch: fetch),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(() {
        pipe.dispose();
        transport.dispose();
      });
      await pipe.start();
      await pumpEventQueue();
      final (int, int) started = running();
      pipe.stop();
      await pumpEventQueue();
      final (int, int) stopped = running();
      expect(started, isNot(stopped));
      transport.connects = 0;
      fetch.drainCalls.clear();
      await check(started, stopped);
    },
    zoneSpecification: ZoneSpecification(
      createPeriodicTimer: (Zone self, ZoneDelegate parent, Zone zone, Duration period, void Function(Timer) tick) {
        final Timer timer = parent.createPeriodicTimer(zone, period, tick);
        timers.add(timer);
        return timer;
      },
    ),
  );

  test('a stop while a start waits for the store leaves nothing running, and the next start runs', () async {
    await withPipe(((int, int) started, (int, int) stopped) async {
      store.gates.add(Completer<void>());
      final Future<void> starting = pipe.start();
      await pumpEventQueue();
      pipe.stop();
      store.gates.single.complete();
      await starting;
      await pumpEventQueue();
      expect((transport.connects, pipe.connectionState), (0, CommPipeConnectionState.disconnected));
      expect(running(), stopped);

      await pipe.start();
      await pumpEventQueue();
      expect((transport.connects, pipe.connectionState), (1, CommPipeConnectionState.connected));
      expect(running(), started);
    });
  });

  for (final (String name, List<int> order, bool isAtOnce) in <(String, List<int>, bool)>[
    ('the first ready first', <int>[0, 1], false),
    ('the second ready first', <int>[1, 0], false),
    ('both ready at once', <int>[0, 1], true),
  ]) {
    test('a stop and a start while the first start waits for the store run once: $name', () async {
      await withPipe(((int, int) started, (int, int) stopped) async {
        final List<String> received = <String>[];
        pipe.on(EventChannel.message).listen((Envelope e) => received.add(e.id));
        store.gates.addAll(<Completer<void>>[Completer<void>(), Completer<void>()]);
        final Future<void> first = pipe.start();
        await pumpEventQueue();
        pipe.stop();
        final Future<void> second = pipe.start();
        await pumpEventQueue();
        for (final int turn in order) {
          store.gates[turn].complete();
          if (!isAtOnce) await pumpEventQueue();
        }
        await Future.wait(<Future<void>>[first, second]);
        await pumpEventQueue();
        expect((transport.connects, pipe.connectionState), (1, CommPipeConnectionState.connected));
        expect(running(), started);

        transport.emit(RawInboundEvent(id: 'one', name: 'direct_message', data: b64('{"text":"hi"}'), senderAddr: 's1', timestamp: 1));
        await Future<void>.delayed(const Duration(milliseconds: 200));
        expect(received, <String>['one']);

        pipe.stop();
        await pumpEventQueue();
        expect(running(), stopped);
      });
    });
  }

  test('a stop and a start while the first start connects fetch once after connecting', () async {
    await withPipe(((int, int) started, (int, int) stopped) async {
      final Completer<void> connecting = transport.connecting = Completer<void>();
      final Future<void> first = pipe.start();
      await pumpEventQueue();
      pipe.stop();
      final Completer<void> connectingAgain = transport.connecting = Completer<void>();
      final Future<void> second = pipe.start();
      await pumpEventQueue();
      expect(fetch.drainCalls, hasLength(2), reason: 'each start asks once beside its connection');
      fetch.drainCalls.clear();
      connecting.complete();
      await first;
      transport.emitConnectionEvent(InboundTransportConnectionState.connecting);
      await pumpEventQueue();
      connectingAgain.complete();
      await second;
      await pumpEventQueue();
      transport.emit(RawInboundEvent(id: 'one', name: 'direct_message', data: b64('{"text":"hi"}'), senderAddr: 's1', timestamp: 1));
      await pumpEventQueue();
      expect(fetch.drainCalls, hasLength(1));
      expect(running(), started);
    });
  });

  test('a stop while a start connects leaves nothing running', () async {
    for (final bool connects in <bool>[true, false]) {
      await withPipe(((int, int) started, (int, int) stopped) async {
        final Completer<void> connecting = transport.connecting = Completer<void>();
        final Future<void> starting = pipe.start();
        await pumpEventQueue();
        expect(transport.connects, 1);
        pipe.stop();
        connects ? connecting.complete() : connecting.completeError(StateError('stopped'));
        await starting;
        await pumpEventQueue();
        expect(running(), stopped);
      });
    }
  });
}
