// PRD-151E §6.7.3 — the `payload` cap per batch node.
//
// One part of a secure-items snapshot (`secure_items_sync`, node
// `sync.secure_items`) may take up to 65 536 characters; every other node keeps
// the global 16 000, except the two group-call nodes (AM-4538, see
// group_call_batch_nodes_test.dart). And the node is in the batch skeleton:
// without it the transport refuses the event ("not in batch schema") and nothing
// is sent.

import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';

const EventType _secureItemsSync = EventType('secure_items_sync', EventChannel.message, batchNode: 'sync.secure_items', b64encode: true);

/// AM-5492 (PRD-319D) — the ARX AI conversation between the account's own devices.
const EventType _aiHistorySync = EventType('ai_history_sync', EventChannel.message, batchNode: 'sync.ai_history', b64encode: true);

final EventTypeRegistry _registry = EventTypeRegistry(<EventType>[...TestEventTypes.values, _secureItemsSync, _aiHistorySync]);

OutboundEnvelope _envelope({required String type, required String id, required int chars}) => OutboundEnvelope(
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

void main() {
  test('only the two own-device sync nodes, the group-call ring and signal and four encrypted 1:1 call nodes have a cap of their own', () {
    expect(kBatchApiMaxInnerPayloadCharsByNode, <String, int>{
      'sync.secure_items': 65536,
      'sync.ai_history': 65536,
      'calls.group.ring': 49152,
      'calls.group.signal': 24576,
      // AM-5007 (PRD-336 §9.3), see e2e_call_batch_nodes_test.dart.
      'calls.e2e.offer': 49152,
      'calls.e2e.accept': 49152,
      'calls.e2e.renegotiate': 49152,
      'calls.e2e.candidates': 49152,
    });
    expect(batchApiMaxInnerPayloadCharsFor('sync.secure_items'), 65536);
    expect(batchApiMaxInnerPayloadCharsFor('messages.send'), kBatchApiMaxInnerPayloadChars);
    expect(kBatchApiMaxInnerPayloadChars, 16000);
  });

  test('the transport config takes the per-node caps by default', () {
    final HttpBatchOutboundTransportConfig config = HttpBatchOutboundTransportConfig(
      endpoint: Uri.parse('https://example.test/v3/messages/batch'),
      registry: _registry,
    );
    expect(config.maxInnerPayloadCharsByNode, kBatchApiMaxInnerPayloadCharsByNode);
    expect(config.maxInnerPayloadChars, kBatchApiMaxInnerPayloadChars);
  });

  test('a secure_items_sync event of 65 536 characters is sent, under sync.secure_items', () async {
    final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

    final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
      _envelope(type: 'secure_items_sync', id: 'sis-1', chars: 65536),
    ]);

    expect(result.success, isTrue);
    expect(_rejectedIds(result), isEmpty);
    expect(bodies, hasLength(1));
    final List<dynamic> items = (bodies.single['sync'] as Map<String, dynamic>)['secure_items'] as List<dynamic>;
    expect(items, hasLength(1));
    final Map<String, dynamic> item = items.single as Map<String, dynamic>;
    expect(item['uuid'], 'sis-1');
    expect(item['type'], 'secure_items_sync');
    expect(item['to'], 'r-sis-1');
    expect((item['payload'] as String).length, 65536);
  });

  test('a secure_items_sync event of 65 537 characters is refused locally, nothing posted', () async {
    final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

    final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
      _envelope(type: 'secure_items_sync', id: 'sis-big', chars: 65537),
    ]);

    expect(result.success, isTrue);
    expect(_rejectedIds(result), <String>['sis-big']);
    expect(bodies, isEmpty);
  });

  test('every other node still refuses 16 001 characters and takes 16 000', () async {
    final List<EventType> others = <EventType>[
      for (final EventType type in TestEventTypes.values)
        if (type.batchNode.isNotEmpty && !kBatchApiMaxInnerPayloadCharsByNode.containsKey(type.batchNode)) type,
    ];
    expect(others, isNotEmpty);
    for (final EventType type in others) {
      expect(type.batchNode, isNot('sync.secure_items'));
      final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
        _envelope(type: type.wireValue, id: 'fits', chars: 16000),
        _envelope(type: type.wireValue, id: 'over', chars: 16001),
      ]);

      expect(_rejectedIds(result), <String>['over'], reason: type.wireValue);
      expect(bodies, hasLength(1), reason: type.wireValue);
    }
  });

  test('in one batch, each event is held to its own node cap', () async {
    final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

    final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
      _envelope(type: 'secure_items_sync', id: 'sync-20k', chars: 20000),
      _envelope(type: 'direct_message', id: 'dm-20k', chars: 20000),
    ]);

    expect(_rejectedIds(result), <String>['dm-20k']);
    final List<dynamic> items = (bodies.single['sync'] as Map<String, dynamic>)['secure_items'] as List<dynamic>;
    expect((items.single as Map<String, dynamic>)['uuid'], 'sync-20k');
    expect((bodies.single['messages'] as Map<String, dynamic>)['send'], isEmpty);
  });

  test('every batch body carries both sync nodes, empty when unused', () async {
    final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

    final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[_envelope(type: 'direct_message', id: 'dm', chars: 10)]);

    expect(result.success, isTrue);
    expect(bodies.single['sync'], <String, dynamic>{'secure_items': <dynamic>[], 'ai_history': <dynamic>[]});
  });

  test('an ai_history_sync event goes under sync.ai_history at 65 536 characters, and is refused above', () async {
    final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

    final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
      _envelope(type: 'ai_history_sync', id: 'ai-fits', chars: 65536),
      _envelope(type: 'ai_history_sync', id: 'ai-big', chars: 65537),
      _envelope(type: 'direct_message', id: 'dm', chars: 10),
    ]);

    expect(_rejectedIds(result), <String>['ai-big']);
    final Map<String, dynamic> sync = bodies.single['sync'] as Map<String, dynamic>;
    expect(
      <Object?>[for (final dynamic item in sync['ai_history'] as List<dynamic>) (item as Map<String, dynamic>)['uuid']],
      <String>['ai-fits'],
    );
    expect(sync['secure_items'], isEmpty);
    expect((bodies.single['messages'] as Map<String, dynamic>)['send'], hasLength(1), reason: 'the rest of the batch still goes');
  });
}
