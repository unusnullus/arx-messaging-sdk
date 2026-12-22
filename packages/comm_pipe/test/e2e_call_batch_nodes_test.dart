// AM-5007 (PRD-336 §3.1, §3.3, §9.3) — the encrypted 1:1 call batch nodes.
//
// Every 1:1 call signalling type has an encrypted twin (`call_e2e_*`) on a node of its own under
// `calls.e2e`. A node missing from the batch template makes the transport throw "not in batch schema" and
// fail the whole batch, and batch-ingest silently drops a node it does not know, so the nodes are in both
// places. Offer, accept, renegotiate and candidates carry a Signal-encrypted, base64 payload about a third
// larger than the plaintext one, so each has a cap of its own in `kBatchApiMaxInnerPayloadCharsByNode`.
// An end or a ring cancel says whether the call timed out in the clear, as `timed_out` on the envelope.

import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';

/// The nine types of PRD-336 §3.1: wire value → batch node.
const Map<String, String> _e2eNodes = <String, String>{
  'call_e2e_offer': 'calls.e2e.offer',
  'call_e2e_accept': 'calls.e2e.accept',
  'call_e2e_candidates': 'calls.e2e.candidates',
  'call_e2e_renegotiate': 'calls.e2e.renegotiate',
  'call_e2e_keepalive': 'calls.e2e.keepalive',
  'call_e2e_reject': 'calls.e2e.reject',
  'call_e2e_end': 'calls.e2e.end',
  'call_e2e_recording_started': 'calls.e2e.recording.started',
  'call_e2e_recording_stopped': 'calls.e2e.recording.stopped',
};

/// The four nodes that carry an SDP or a candidate list.
const List<String> _bigNodes = <String>['calls.e2e.offer', 'calls.e2e.accept', 'calls.e2e.renegotiate', 'calls.e2e.candidates'];

OutboundEnvelope _envelope({
  required String type,
  required String id,
  int chars = 10,
  Map<String, dynamic> metadata = const <String, dynamic>{},
}) => OutboundEnvelope(
  eventId: id,
  type: type,
  recipientAddr: 'r-$id',
  encodedPayload: 'p' * chars,
  timestamp: 1700000000,
  metadata: metadata,
);

/// A transport over the test registry that records every body it posts.
({HttpBatchOutboundTransport transport, List<Map<String, dynamic>> bodies}) _transport() {
  final List<Map<String, dynamic>> bodies = <Map<String, dynamic>>[];
  final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
    config: HttpBatchOutboundTransportConfig(
      endpoint: Uri.parse('https://example.test/v3/messages/batch'),
      registry: kTestEventTypeRegistry,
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

/// The list a batch body holds under [node] (`calls.e2e.recording.started` and the like).
List<Map<String, dynamic>> _itemsAt(Map<String, dynamic> body, String node) {
  dynamic cursor = body;
  for (final String part in node.split('.')) {
    cursor = (cursor as Map<String, dynamic>)[part];
  }
  return <Map<String, dynamic>>[for (final dynamic item in cursor as List<dynamic>) item as Map<String, dynamic>];
}

void main() {
  group('the template', () {
    test('carries every calls.e2e node, empty when unused', () async {
      final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[_envelope(type: 'direct_message', id: 'dm')]);

      expect(result.success, isTrue);
      expect((bodies.single['calls'] as Map<String, dynamic>)['e2e'], <String, dynamic>{
        'offer': <dynamic>[],
        'accept': <dynamic>[],
        'candidates': <dynamic>[],
        'renegotiate': <dynamic>[],
        'keepalive': <dynamic>[],
        'reject': <dynamic>[],
        'end': <dynamic>[],
        'recording': <String, dynamic>{'started': <dynamic>[], 'stopped': <dynamic>[]},
      });
    });

    test('the test fixture declares exactly the nine nodes of PRD-336 §3.1', () {
      final Map<String, String> declared = <String, String>{
        for (final EventType type in TestEventTypes.values)
          if (type.wireValue.startsWith('call_e2e_')) type.wireValue: type.batchNode,
      };
      expect(declared, _e2eNodes);
    });

    // Regression: without the `calls.e2e` skeleton the send threw
    // StateError('Batch node "calls.e2e.offer" is not in batch schema') and failed
    // the whole batch, the plaintext call event beside it included.
    test('places each call_e2e_* type under its own node, one batch, none rejected', () async {
      final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
        for (final MapEntry<String, String> e in _e2eNodes.entries) _envelope(type: e.key, id: 'id-${e.key}'),
        _envelope(type: 'end_call', id: 'plain-end'),
      ]);

      expect(result.success, isTrue);
      expect(_rejectedIds(result), isEmpty);
      expect(bodies, hasLength(1));
      for (final MapEntry<String, String> e in _e2eNodes.entries) {
        final List<Map<String, dynamic>> items = _itemsAt(bodies.single, e.value);
        expect(items, hasLength(1), reason: e.value);
        expect(items.single['uuid'], 'id-${e.key}', reason: e.value);
        expect(items.single['to'], 'r-id-${e.key}', reason: e.value);
        expect(items.single['type'], e.key, reason: e.value);
      }
      expect(_itemsAt(bodies.single, 'calls.end').single['uuid'], 'plain-end');
    });
  });

  group('timed_out', () {
    Future<Map<String, dynamic>> sendEnd(Map<String, dynamic> metadata) async {
      final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();
      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
        _envelope(type: 'call_e2e_end', id: 'end-1', metadata: metadata),
      ]);
      expect(result.success, isTrue);
      expect(_rejectedIds(result), isEmpty);
      return _itemsAt(bodies.single, 'calls.e2e.end').single;
    }

    test('timedOut: true gives timed_out: true on the envelope, beside message_id', () async {
      final Map<String, dynamic> item = await sendEnd(<String, dynamic>{'callMessageId': 'call-1', 'timedOut': true});

      expect(item['timed_out'], isTrue);
      expect(item['message_id'], 'call-1');
    });

    test('timedOut: false is sent as false, not left out', () async {
      final Map<String, dynamic> item = await sendEnd(<String, dynamic>{'callMessageId': 'call-1', 'timedOut': false});

      expect(item.containsKey('timed_out'), isTrue);
      expect(item['timed_out'], isFalse);
    });

    test('no timedOut gives no timed_out key', () async {
      final Map<String, dynamic> item = await sendEnd(<String, dynamic>{'callMessageId': 'call-1'});

      expect(item.containsKey('timed_out'), isFalse);
      expect(item['message_id'], 'call-1');
    });
  });

  group('payload caps', () {
    test('the four nodes with an SDP or a candidate list are at 49152 in the cap map', () {
      for (final String node in _bigNodes) {
        expect(kBatchApiMaxInnerPayloadCharsByNode[node], 49152, reason: node);
        expect(batchApiMaxInnerPayloadCharsFor(node), 49152, reason: node);
      }
      // The other calls.e2e nodes keep the global cap.
      for (final String node in _e2eNodes.values.where((String n) => !_bigNodes.contains(n))) {
        expect(kBatchApiMaxInnerPayloadCharsByNode.containsKey(node), isFalse, reason: node);
        expect(batchApiMaxInnerPayloadCharsFor(node), kBatchApiMaxInnerPayloadChars, reason: node);
      }
    });

    for (final MapEntry<String, String> e in _e2eNodes.entries) {
      final bool big = _bigNodes.contains(e.value);
      final int cap = big ? 49152 : 16000;
      test('${e.key}: ${cap + 1} characters are refused locally, $cap are sent', () async {
        final (:HttpBatchOutboundTransport transport, :List<Map<String, dynamic>> bodies) = _transport();

        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
          _envelope(type: e.key, id: 'fits', chars: cap),
          _envelope(type: e.key, id: 'over', chars: cap + 1),
        ]);

        expect(result.success, isTrue);
        expect(_rejectedIds(result), <String>['over']);
        expect(bodies, hasLength(1));
        final List<Map<String, dynamic>> items = _itemsAt(bodies.single, e.value);
        expect(items.map((Map<String, dynamic> i) => i['uuid']), <String>['fits']);
        expect((items.single['payload'] as String).length, cap);
      });
    }
  });
}
