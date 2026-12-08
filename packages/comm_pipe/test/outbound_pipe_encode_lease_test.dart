import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-497 (PRD-332 D9) — a push handler that encrypts (a reply from a notification) and the app can both advance one Signal
/// session, so the pipe holds the host's lease around the encode of each encrypted event, one recipient at a time, and never
/// encrypts without it.
void main() {
  group('OutboundPipe acquireEncodeLease (AM-497)', () {
    late InMemoryEventStore store;
    late CodecRegistry codecs;
    late List<String> timeline;

    OutboundPipe buildPipe(Future<void Function()?> Function()? lease) => OutboundPipe(
      store: store,
      transport: MockOutboundTransport(),
      codecs: codecs,
      statusTracker: StatusTracker(),
      clock: _Clock(DateTime.utc(2025, 1, 1)),
      registry: kTestEventTypeRegistry,
      acquireEncodeLease: lease,
    );

    Future<void Function()?> recordingLease() async {
      timeline.add('lease');
      return () => timeline.add('release');
    }

    setUp(() {
      store = InMemoryEventStore();
      codecs = CodecRegistry();
      timeline = <String>[];
      codecs.register(TestEventTypes.directMessage, _RecordingCodec(timeline));
      codecs.register(EventType.commPipeAck, _RecordingCodec(timeline));
    });

    test('one lease per recipient, around its encode only', () async {
      final OutboundPipe pipe = buildPipe(recordingLease);

      await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'hi'}, recipients: <String>['a', 'b']);

      expect(timeline, <String>['lease', 'encode:a', 'release', 'lease', 'encode:b', 'release']);
      expect(store.outbound.map((OutboundEntry e) => e.recipientAddr), <String>['a', 'b']);
      expect(store.outbound.every((OutboundEntry e) => e.seqno != null), isTrue, reason: 'the seqno is allocated under the lease');
      pipe.dispose();
    });

    test('a plaintext event never asks for the lease', () async {
      expect(EventType.commPipeAck.encrypt, isFalse);
      final OutboundPipe pipe = buildPipe(recordingLease);

      await pipe.enqueue(
        type: EventType.commPipeAck,
        payload: <String, dynamic>{
          'acknowledgedEventUuids': <String>['x'],
        },
        recipients: <String>['a'],
      );

      expect(timeline, <String>['encode:a'], reason: 'acks go out while a decode pass holds the lease; they must not wait for it');
      pipe.dispose();
    });

    test('a refused lease fails that recipient without encrypting, and the fan-out continues', () async {
      final OutboundPipe pipe = buildPipe(() async {
        if (timeline.isEmpty) {
          timeline.add('refused');
          return null;
        }
        return recordingLease();
      });

      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'hi'},
        recipients: <String>['a', 'b'],
      );

      expect(timeline, <String>['refused', 'lease', 'encode:b', 'release']);
      expect(tickets['a']!.currentStatus, EventStatus.failed);
      expect(store.outbound.map((OutboundEntry e) => e.recipientAddr), <String>['b']);
      pipe.dispose();
    });

    test('a host that throws counts as refused', () async {
      final OutboundPipe pipe = buildPipe(() async => throw StateError('app group container unavailable'));

      final Map<String, SendTicket> tickets = await pipe.enqueue(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'hi'},
        recipients: <String>['a'],
      );

      expect(timeline, isEmpty);
      expect(tickets['a']!.currentStatus, EventStatus.failed);
      expect(store.outbound, isEmpty);
      pipe.dispose();
    });

    test('the lease is released when the encode throws, and a throwing release does not break the send', () async {
      codecs.register(TestEventTypes.directMessage, _RecordingCodec(timeline, failFor: 'a'));
      OutboundPipe pipe = buildPipe(recordingLease);

      await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'hi'}, recipients: <String>['a', 'b']);

      expect(timeline, <String>['lease', 'encode:a', 'release', 'lease', 'encode:b', 'release']);
      expect(store.outbound.map((OutboundEntry e) => e.recipientAddr), <String>['b']);
      pipe.dispose();

      timeline.clear();
      pipe = buildPipe(
        () async =>
            () => throw StateError('flock failed'),
      );
      await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'hi'}, recipients: <String>['b']);
      expect(timeline, <String>['encode:b']);
      expect(store.outbound.last.recipientAddr, 'b', reason: 'encoded and stored; only the release failed');
      pipe.dispose();
    });

    test('without a lease the behaviour is unchanged', () async {
      final OutboundPipe pipe = buildPipe(null);

      await pipe.enqueue(type: TestEventTypes.directMessage, payload: <String, dynamic>{'text': 'hi'}, recipients: <String>['a']);

      expect(timeline, <String>['encode:a']);
      expect(store.outbound, hasLength(1));
      pipe.dispose();
    });
  });
}

final class _RecordingCodec implements EventCodec {
  _RecordingCodec(this.timeline, {this.failFor});

  final List<String> timeline;
  final String? failFor;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async {
    timeline.add('encode:$recipientId');
    if (recipientId == failFor) {
      throw StateError('SessionNotEstablished');
    }
    return '{}';
  }

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => <String, dynamic>{};
}

final class _Clock implements Clock {
  _Clock(this._now);

  final DateTime _now;

  @override
  Future<DateTime> now() async => _now;
}
