import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

const String _connection = 'AAECAwQFBgcICQoLDA0ODw';
const String _id = '22222222-2222-4222-8222-222222222222';
const String _ciphertext = 'Zml4dHVyZS1jaXBoZXJ0ZXh0';
const EventType _control = EventType('business_optout', EventChannel.other, batchNode: 'messages.business_optout', b64encode: true);
const EventType _ordinary = EventType('direct_message', EventChannel.message, batchNode: 'messages.send', b64encode: true);

OutboundEnvelope _event({
  String eventId = _id,
  String type = 'business_optout',
  String recipient = '123::human-device',
  String ciphertext = _ciphertext,
  Map<String, dynamic> metadata = const <String, dynamic>{'connection_id': _connection},
}) => OutboundEnvelope(
  eventId: eventId,
  type: type,
  recipientAddr: recipient,
  encodedPayload: ciphertext,
  timestamp: 1793793600123,
  seqno: 42,
  metadata: metadata,
);

void main() {
  late List<String> requests;
  HttpBatchOutboundTransport transport({EventTypeRegistry? registry}) => HttpBatchOutboundTransport(
    config: HttpBatchOutboundTransportConfig(
      endpoint: Uri.parse('https://example.test/api/v3/batch'),
      registry: registry ?? EventTypeRegistry(<EventType>[_ordinary, _control]),
      nowMs: () => 1793793600999,
      post: ({required Uri uri, required Map<String, String> headers, required String body, required Duration timeout}) async {
        requests.add(body);
        return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1793793600999}');
      },
    ),
  );
  setUp(() => requests = <String>[]);

  test('business optout batch sends only the approved outer selector and original encrypted envelope', () async {
    final BatchResult result = await transport().sendBatch(<OutboundEnvelope>[
      _event(
        metadata: <String, dynamic>{
          'connection_id': _connection,
          'owner': 'client-supplied-owner-must-not-escape',
          'peer': 'client-supplied-peer-must-not-escape',
          'bot_id': '9001',
          'state': 'opted_out',
          'at': 1,
          'chatId': 'private-chat-must-not-escape',
          'pushCollapseKey': 'private-push-must-not-escape',
          'isVideo': true,
          'sendPush': false,
        },
      ),
    ]);
    expect(result.success, isTrue);
    final Map<String, dynamic> messages = (jsonDecode(requests.single) as Map<String, dynamic>)['messages'] as Map<String, dynamic>;
    expect(messages['send'], isEmpty);
    expect(messages['business_optout'], <Map<String, dynamic>>[
      <String, dynamic>{
        'to': '123::human-device',
        'payload': _ciphertext,
        'uuid': _id,
        'seqno': 42,
        'timestamp': '1793793600123',
        'type': 'business_optout',
        'connection_id': _connection,
        'encryption_type': 'pair_wise',
        'send_push': false,
      },
    ]);
  });

  test('ordinary batch JSON remains identical with or without optout metadata and has no new node', () async {
    final HttpBatchOutboundTransport sender = transport();
    await sender.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', metadata: const <String, dynamic>{})]);
    await sender.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message')]);
    expect(requests, hasLength(2));
    expect(requests.first, requests.last);
    final Map<String, dynamic> messages = (jsonDecode(requests.first) as Map<String, dynamic>)['messages'] as Map<String, dynamic>;
    expect(messages.containsKey('business_optout'), isFalse);
    expect((messages['send'] as List<dynamic>).single, isNot(contains('connection_id')));
  });

  test('business optout invalid selectors are terminal locally before HTTP without exposing metadata', () async {
    for (final Object? invalid in <Object?>[null, 1, '', 'A' * 129, 'é' * 65, String.fromCharCode(0xd800)]) {
      final BatchResult result = await transport().sendBatch(<OutboundEnvelope>[
        _event(metadata: <String, dynamic>{if (invalid != null) 'connection_id': invalid}),
      ]);
      expect(result.eventResults.single.disposition, EventDisposition.rejected);
      expect(result.eventResults.single.eventId, _id);
      expect(requests, isEmpty);
    }
  });

  test('business optout preserves opaque connection selectors by exact UTF8 bytes without normalization', () async {
    for (final String selector in <String>['opaque-connection-id', ' x ', 'é' * 64]) {
      await transport().sendBatch(<OutboundEnvelope>[
        _event(metadata: <String, dynamic>{'connection_id': selector}),
      ]);
      final Map<String, dynamic> messages = (jsonDecode(requests.last) as Map<String, dynamic>)['messages'] as Map<String, dynamic>;
      expect(((messages['business_optout'] as List<dynamic>).single as Map<String, dynamic>)['connection_id'], selector);
    }
    expect(requests, hasLength(3));
  });

  test('business optout requires a canonical nonnil UUID and bounded nonempty encoded bytes before HTTP', () async {
    for (final String invalid in <String>[
      '',
      'not-a-uuid',
      '00000000-0000-0000-0000-000000000000',
      'ABCDEFAB-1234-4234-8234-123456789012',
    ]) {
      final BatchResult result = await transport().sendBatch(<OutboundEnvelope>[_event(eventId: invalid)]);
      expect(result.eventResults.single.disposition, EventDisposition.rejected);
    }
    for (final String invalid in <String>['', 'A' * 16001, 'é' * 8001]) {
      final BatchResult result = await transport().sendBatch(<OutboundEnvelope>[_event(ciphertext: invalid)]);
      expect(result.eventResults.single.disposition, EventDisposition.rejected);
    }
    expect(requests, isEmpty);
    final BatchResult maximum = await transport().sendBatch(<OutboundEnvelope>[_event(ciphertext: 'A' * 16000)]);
    expect(maximum.success, isTrue);
    expect(requests, hasLength(1));
  });

  test('business optout endpoint bare and group-key envelopes never reach HTTP', () async {
    for (final String recipient in <String>['123', '123::', '::human-device', '123::botc_endpoint', '123::human::extra']) {
      final BatchResult result = await transport().sendBatch(<OutboundEnvelope>[_event(recipient: recipient)]);
      expect(result.eventResults.single.disposition, EventDisposition.rejected);
    }
    final BatchResult group = await transport().sendBatch(<OutboundEnvelope>[
      _event(metadata: <String, dynamic>{'connection_id': _connection, 'encryptionType': 'sk'}),
    ]);
    expect(group.eventResults.single.disposition, EventDisposition.rejected);
    expect(requests, isEmpty);
  });

  test('business optout cannot be remapped to messages.send by a different catalogue', () async {
    final BatchResult result = await transport(
      registry: EventTypeRegistry(<EventType>[
        _ordinary,
        const EventType('business_optout', EventChannel.other, batchNode: 'messages.send', b64encode: true),
      ]),
    ).sendBatch(<OutboundEnvelope>[_event()]);
    expect(result.eventResults.single.disposition, EventDisposition.rejected);
    expect(requests, isEmpty);
  });

  test('invalid business optout does not suppress an ordinary event in the same batch', () async {
    final BatchResult result = await transport().sendBatch(<OutboundEnvelope>[
      _event(metadata: const <String, dynamic>{}),
      _event(type: 'direct_message', eventId: '33333333-3333-4333-8333-333333333333'),
    ]);
    expect(result.success, isTrue);
    expect(result.eventResults.single.disposition, EventDisposition.rejected);
    final Map<String, dynamic> messages = (jsonDecode(requests.single) as Map<String, dynamic>)['messages'] as Map<String, dynamic>;
    expect(messages.containsKey('business_optout'), isFalse);
    expect(messages['send'], hasLength(1));
  });

  test('business optout transport retry preserves the same ciphertext UUID timestamp sequence and selector', () async {
    final HttpBatchOutboundTransport sender = transport();
    final OutboundEnvelope original = _event();
    await sender.sendBatch(<OutboundEnvelope>[original]);
    await sender.sendBatch(<OutboundEnvelope>[original]);
    expect(requests, hasLength(2));
    expect(requests.first, requests.last);
  });
}
