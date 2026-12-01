import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-4509 (PRD-329 D7) — the push handler and the app can both advance the Signal ratchet, so the pipe holds the host's lease
/// for the whole of a decode pass, and never decodes without it.
void main() {
  group('InboundPipe acquireDecodeLease (AM-4509)', () {
    late InMemoryEventStore store;
    late MockInboundTransport transport;
    late OutboundPipe ackOutbound;
    late CodecRegistry codecs;
    late Dispatcher dispatcher;
    late List<String> timeline;
    late InboundPipe pipe;

    InboundPipe buildPipe(Future<void Function()?> Function()? lease) => InboundPipe(
      transport: transport,
      store: store,
      codecs: codecs,
      dispatcher: dispatcher,
      ackOutbound: ackOutbound,
      clock: _Clock(DateTime.utc(2025, 1, 1)),
      registry: kTestEventTypeRegistry,
      acquireDecodeLease: lease,
    );

    void stage(String id) =>
        store.inbound.add(InboundEntry(eventId: id, eventName: 'direct_message', rawData: 'cipher', senderAddr: 'peer', timestamp: 1));

    setUp(() {
      store = InMemoryEventStore();
      transport = MockInboundTransport();
      codecs = CodecRegistry();
      dispatcher = Dispatcher();
      timeline = <String>[];
      codecs.register(TestEventTypes.directMessage, _RecordingCodec(timeline));
      ackOutbound = OutboundPipe(
        store: store,
        transport: MockOutboundTransport(),
        codecs: codecs,
        statusTracker: StatusTracker(),
        clock: _Clock(DateTime.utc(2025, 1, 1)),
        registry: kTestEventTypeRegistry,
      );
      pipe = buildPipe(() async {
        timeline.add('lease');
        return () => timeline.add('release');
      });
    });

    tearDown(() {
      pipe.dispose();
      transport.dispose();
    });

    test('the lease is held across every decode of a pass and released after the last', () async {
      stage('a');
      stage('b');

      await pipe.processQueue();

      expect(timeline, <String>['lease', 'decode', 'decode', 'release'], reason: 'one lease per pass, around all of its decodes');
    });

    test('a pass with nothing to decode never asks for the lease', () async {
      await pipe.processQueue();
      await pipe.processQueue();

      expect(timeline, isEmpty, reason: 'processQueue runs every tick: an idle one must not touch the host lock');
    });

    test('a lease the other process holds skips the pass: nothing is claimed or decoded, and the rows stay pending', () async {
      pipe.dispose();
      pipe = buildPipe(() async {
        timeline.add('lease-refused');
        return null;
      });
      stage('a');

      final int processed = await pipe.processQueue();

      expect(processed, 0);
      expect(timeline, <String>['lease-refused']);
      expect(
        store.inbound.single.status,
        InboundEntryStatus.pending,
        reason: 'untouched: not claimed, not retried, not counted against it',
      );
    });

    test('the row is decoded on the next pass once the lease comes free', () async {
      bool free = false;
      pipe.dispose();
      pipe = buildPipe(() async => free ? () => timeline.add('release') : null);
      stage('a');

      await pipe.processQueue();
      expect(timeline, isEmpty);

      free = true;
      await pipe.processQueue();
      expect(timeline, <String>['decode', 'release']);
    });

    test('a host that throws counts as not available, and a throwing release does not break the pass', () async {
      pipe.dispose();
      pipe = buildPipe(() async => throw StateError('app group container unavailable'));
      stage('a');
      expect(await pipe.processQueue(), 0);
      expect(timeline, isEmpty);

      pipe.dispose();
      pipe = buildPipe(
        () async =>
            () => throw StateError('flock failed'),
      );
      expect(await pipe.processQueue(), 1, reason: 'the row was decoded; only the release failed');
      expect(timeline, <String>['decode']);
    });

    test('the lease is released even when a decode throws', () async {
      codecs.register(TestEventTypes.directMessage, _RecordingCodec(timeline, failOn: 'cipher'));
      stage('a');

      await pipe.processQueue();

      expect(timeline.first, 'lease');
      expect(timeline.last, 'release');
    });

    test('without a lease the behaviour is unchanged', () async {
      pipe.dispose();
      pipe = buildPipe(null);
      stage('a');

      await pipe.processQueue();

      expect(timeline, <String>['decode']);
    });
  });
}

final class _RecordingCodec implements EventCodec {
  _RecordingCodec(this.timeline, {this.failOn});

  final List<String> timeline;
  final String? failOn;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => '{}';

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    timeline.add('decode');
    if (failOn == encodedPayload) {
      throw StateError('decode failed');
    }
    return <String, dynamic>{};
  }
}

final class _Clock implements Clock {
  _Clock(this._now);

  final DateTime _now;

  @override
  Future<DateTime> now() async => _now;
}
