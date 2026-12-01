// AM-4538 (PRD-330A §6.5) — the group-call batch nodes.
//
// Each group-call event type has a node of its own under `calls.group`:
// `calls.group.ring`, `calls.group.ring_cancel` and `calls.group.signal`. A node
// missing from the batch template makes the transport throw "not in batch
// schema" and fail the whole batch, and batch-ingest silently drops a node it
// does not know, so the nodes are in both places. `ring` and `signal` carry a
// bigger `payload` than the global cap, so each has an entry of its own in
// `kBatchApiMaxInnerPayloadCharsByNode`.

import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';

// Mirror the app's `group_call_ring`, `group_call_ring_cancel` and `group_call_signal`.
const EventType _groupCallRing = EventType('group_call_ring', EventChannel.call, batchNode: 'calls.group.ring', b64encode: true);
const EventType _groupCallRingCancel = EventType(
  'group_call_ring_cancel',
  EventChannel.call,
  batchNode: 'calls.group.ring_cancel',
  b64encode: true,
);
const EventType _groupCallSignal = EventType('group_call_signal', EventChannel.call, batchNode: 'calls.group.signal', b64encode: true);

final EventTypeRegistry _registry = EventTypeRegistry(<EventType>[
  ...TestEventTypes.values,
  _groupCallRing,
  _groupCallRingCancel,
  _groupCallSignal,
]);

/// How the app derives the smallest `payload` cap that admits a body of [maxBodyBytes]: base64 of the
/// body, plus 1 024 characters for the envelope.
int _capFloorFor(int maxBodyBytes) => (maxBodyBytes + 2) ~/ 3 * 4 + 1024;

OutboundEnvelope _envelope({required String type, required String id, int chars = 10}) => OutboundEnvelope(
  eventId: id,
  type: type,
  recipientAddr: 'r-$id',
  encodedPayload: 'p' * chars,
  timestamp: 1700000000,
  metadata: const <String, dynamic>{},
);

/// A transport over [_registry] that records every body it posts.
({HttpBatchOutboundTransport transport, List<Map<String, dynamic>> bodies}) _transport() {
  final List<Map<String, dynamic>> bodies = <Map<String, dynamic>>[];
  final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
    config: HttpBatchOutboundTransportConfig(
      endpoint: Uri.parse('https://example.test/v3/messages/batch'),
      registry: _registry,
      nowMs: () => 1,
      post: ({required uri, required headers, required body, required timeout}) async {
        bodies.add(jsonDecode(body) as Map<String, dynamic>);
        return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":2}');
      },
    ),
  );
  return (transport: transport, bodies: bodies);
}

List<String> _rejectedIds(BatchResult result) => <String>[
  for (final EventResult e in result.eventResults)
    if (e.disposition == EventDisposition.rejected) e.eventId,
];

Map<String, dynamic> _group(Map<String, dynamic> body) => (body['calls'] as Map<String, dynamic>)['group'] as Map<String, dynamic>;

List<Map<String, dynamic>> _items(Map<String, dynamic> body, String node) => <Map<String, dynamic>>[
  for (final dynamic item in _group(body)[node] as List<dynamic>) item as Map<String, dynamic>,
];

void main() {
  group('the template', () {
    test('carries calls.group.ring, ring_cancel and signal, empty when unused', () async {
      final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[_envelope(type: 'direct_message', id: 'dm')]);

      expect(result.success, isTrue);
      expect(_group(bodies.single), <String, dynamic>{'ring': <dynamic>[], 'ring_cancel': <dynamic>[], 'signal': <dynamic>[]});
    });

    // Regression: without the `calls.group` skeleton the send threw
    // StateError('Batch node "calls.group.ring" is not in batch schema') and failed
    // the whole batch, the 1:1 call event beside them included.
    test('places group_call_ring, group_call_ring_cancel and group_call_signal under calls.group.*', () async {
      final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
        _envelope(type: 'group_call_ring', id: 'ring-1'),
        _envelope(type: 'group_call_ring_cancel', id: 'cancel-1'),
        _envelope(type: 'group_call_signal', id: 'signal-1'),
        _envelope(type: 'end_call', id: 'end-1'),
      ]);

      expect(result.success, isTrue);
      expect(_rejectedIds(result), isEmpty);
      expect(bodies, hasLength(1));
      for (final (String node, String id, String type) in <(String, String, String)>[
        ('ring', 'ring-1', 'group_call_ring'),
        ('ring_cancel', 'cancel-1', 'group_call_ring_cancel'),
        ('signal', 'signal-1', 'group_call_signal'),
      ]) {
        final List<Map<String, dynamic>> items = _items(bodies.single, node);
        expect(items, hasLength(1), reason: 'calls.group.$node');
        expect(items.single['uuid'], id, reason: 'calls.group.$node');
        expect(items.single['to'], 'r-$id', reason: 'calls.group.$node');
        expect(items.single['type'], type, reason: 'calls.group.$node');
      }
      final List<dynamic> end = (bodies.single['calls'] as Map<String, dynamic>)['end'] as List<dynamic>;
      expect((end.single as Map<String, dynamic>)['uuid'], 'end-1');
    });

    test('keeps one event per device: several rings in one batch land in the same node', () async {
      final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

      await transport.sendBatch(<OutboundEnvelope>[for (var i = 0; i < 6; i++) _envelope(type: 'group_call_ring', id: 'ring-$i')]);

      expect(_items(bodies.single, 'ring').map((Map<String, dynamic> e) => e['uuid']), <String>[
        'ring-0',
        'ring-1',
        'ring-2',
        'ring-3',
        'ring-4',
        'ring-5',
      ]);
      expect(_items(bodies.single, 'signal'), isEmpty);
      expect(_items(bodies.single, 'ring_cancel'), isEmpty);
    });
  });

  group('the payload caps', () {
    test('ring is 49 152, signal is 24 576, ring_cancel keeps the global 16 000', () {
      expect(kBatchApiMaxInnerPayloadCharsByNode['calls.group.ring'], 49152);
      expect(kBatchApiMaxInnerPayloadCharsByNode['calls.group.signal'], 24576);
      expect(kBatchApiMaxInnerPayloadCharsByNode.containsKey('calls.group.ring_cancel'), isFalse);
      expect(batchApiMaxInnerPayloadCharsFor('calls.group.ring'), 49152);
      expect(batchApiMaxInnerPayloadCharsFor('calls.group.signal'), 24576);
      expect(batchApiMaxInnerPayloadCharsFor('calls.group.ring_cancel'), 16000);
      expect(kBatchApiMaxInnerPayloadChars, 16000);
    });

    test('each cap holds the body the app admits: 32 KiB ring, 4 KiB cancel, 16 KiB signal', () {
      expect(_capFloorFor(32 * 1024), 44716);
      expect(_capFloorFor(4 * 1024), 6488);
      expect(_capFloorFor(16 * 1024), 22872);
      expect(batchApiMaxInnerPayloadCharsFor('calls.group.ring'), greaterThanOrEqualTo(44716));
      expect(batchApiMaxInnerPayloadCharsFor('calls.group.ring_cancel'), greaterThanOrEqualTo(6488));
      expect(batchApiMaxInnerPayloadCharsFor('calls.group.signal'), greaterThanOrEqualTo(22872));
    });

    test('the transport config takes them by default', () {
      final HttpBatchOutboundTransportConfig config = HttpBatchOutboundTransportConfig(
        endpoint: Uri.parse('https://example.test/v3/messages/batch'),
        registry: _registry,
      );
      expect(config.maxInnerPayloadCharsByNode['calls.group.ring'], 49152);
      expect(config.maxInnerPayloadCharsByNode['calls.group.signal'], 24576);
    });

    for (final (String type, String node, int cap) in <(String, String, int)>[
      ('group_call_ring', 'ring', 49152),
      ('group_call_signal', 'signal', 24576),
      ('group_call_ring_cancel', 'ring_cancel', 16000),
    ]) {
      test('$type: $cap characters are sent under calls.group.$node, one more is refused locally', () async {
        final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
          _envelope(type: type, id: 'fits', chars: cap),
          _envelope(type: type, id: 'over', chars: cap + 1),
        ]);

        expect(result.success, isTrue);
        expect(_rejectedIds(result), <String>['over']);
        expect(bodies, hasLength(1));
        final List<Map<String, dynamic>> items = _items(bodies.single, node);
        expect(items.map((Map<String, dynamic> e) => e['uuid']), <String>['fits']);
        expect((items.single['payload'] as String).length, cap);
      });
    }

    test('a ring of 44 716 characters, the smallest the app can need, is sent', () async {
      final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
        _envelope(type: 'group_call_ring', id: 'floor', chars: 44716),
      ]);

      expect(_rejectedIds(result), isEmpty);
      expect(_items(bodies.single, 'ring'), hasLength(1));
    });

    test('in one batch each group-call event is held to its own node cap', () async {
      final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
        _envelope(type: 'group_call_ring', id: 'ring-30k', chars: 30000),
        _envelope(type: 'group_call_signal', id: 'signal-30k', chars: 30000),
        _envelope(type: 'group_call_ring_cancel', id: 'cancel-20k', chars: 20000),
      ]);

      expect(_rejectedIds(result), <String>['signal-30k', 'cancel-20k']);
      expect(_items(bodies.single, 'ring').map((Map<String, dynamic> e) => e['uuid']), <String>['ring-30k']);
      expect(_items(bodies.single, 'signal'), isEmpty);
      expect(_items(bodies.single, 'ring_cancel'), isEmpty);
    });
  });
}
