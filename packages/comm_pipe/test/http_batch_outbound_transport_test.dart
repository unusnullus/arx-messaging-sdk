import 'dart:async';
import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';

void main() {
  group('HttpBatchOutboundTransport', () {
    test('returns success with empty recipient list on empty batch', () async {
      var callCount = 0;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            callCount++;
            return const HttpBatchPostResponse(statusCode: 200, body: '{}');
          },
        ),
      );

      final result = await transport.sendBatch(const <OutboundEnvelope>[]);

      expect(callCount, 0);
      expect(result.success, isTrue);
      expect(result.serverTimestamp, 0);
      expect(result.recipientResults, isEmpty);
    });

    test('groups mixed event types into request categories', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'direct_message', id: 'm1'),
        _event(type: 'incoming_call', id: 'c1'),
        _event(type: 'chat_typing', id: 'ch1'),
        _event(type: 'file_metadata', id: 'f1'),
        _event(type: 'message_ack', id: 's1'),
      ]);

      final messages = sentBody['messages'] as Map<String, dynamic>;
      final calls = sentBody['calls'] as Map<String, dynamic>;
      final chats = sentBody['chats'] as Map<String, dynamic>;
      final files = sentBody['files'] as Map<String, dynamic>;

      expect((messages['send'] as List).length, 1);
      expect((messages['acknowledge'] as List).length, 1);
      expect((calls['offer'] as List).length, 1);
      expect((chats['typing'] as List).length, 1);
      expect(((files['metadata'] as Map<String, dynamic>)['attachment'] as List).length, 1);
    });

    test('maps protocol event names to protocol schema destinations', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'user_message', id: 'm-user'),
        _event(type: 'message_reaction', id: 'm-react'),
        _event(type: 'poll_message', id: 'm-poll'),
        _event(type: 'poll_vote', id: 'm-poll-vote'),
        _event(type: 'seen_message', id: 'm-seen'),
        _event(type: 'message_delivered', id: 'm-delivered'),
        _event(type: 'message_deleted', id: 'm-del'),
        _event(type: 'file_metadata', id: 'f-metadata'),
        _event(type: 'file_offer_candidate_add', id: 'f-cand'),
        _event(type: 'file_offer_create', id: 'f-offer'),
        _event(type: 'file_offer_accept', id: 'f-accept'),
        _event(type: 'accepted_call', id: 'c-accept'),
        _event(type: 'call_candidate_add', id: 'c-cand'),
        _event(type: 'renegotiate_call', id: 'c-reneg'),
        _event(type: 'reject_call', id: 'c-reject'),
        _event(type: 'end_call', id: 'c-end'),
        _event(type: 'chat_settings', id: 'chat-settings'),
        _event(type: 'chat_event', id: 'chat-event'),
        _event(type: 'chat_deleted', id: 'chat-delete'),
        _event(type: 'restore_ack', id: 'restore'),
      ]);

      final messages = sentBody['messages'] as Map<String, dynamic>;
      final files = sentBody['files'] as Map<String, dynamic>;
      final calls = sentBody['calls'] as Map<String, dynamic>;
      final chats = sentBody['chats'] as Map<String, dynamic>;
      final contacts = sentBody['contacts'] as Map<String, dynamic>;

      expect((messages['user'] as List).length, 1);
      expect((messages['react'] as List).length, 1);
      expect((messages['poll'] as List).length, 1);
      expect((messages['poll_vote'] as List).length, 1);
      expect((messages['seen'] as List).length, 1);
      expect((messages['delivered'] as List).length, 1);
      expect((messages['delete'] as List).length, 1);

      final metadata = files['metadata'] as Map<String, dynamic>;
      expect((metadata['attachment'] as List).length, 1);
      expect(((files['candidate'] as Map<String, dynamic>)['add'] as List).length, 1);
      expect((files['offers'] as List).length, 1);
      expect((files['accepts'] as List).length, 1);

      expect((calls['accept'] as List).length, 1);
      expect(((calls['candidate'] as Map<String, dynamic>)['add'] as List).length, 1);
      expect((calls['reject'] as List).length, 1);
      expect((calls['end'] as List).length, 1);
      expect((calls['renegotiate'] as List).length, 1);

      expect((chats['settings'] as List).length, 1);
      expect((chats['events'] as List).length, 1);
      expect((chats['delete'] as List).length, 1);
      expect((contacts['restore_ack'] as List).length, 1);
    });

    // PRD-273 — flat sibling leaves; poll_vote must not nest under messages.poll.
    test('places poll_message under messages.poll and poll_vote under messages.poll_vote', () async {
      late Map<String, dynamic> sentBody;
      final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[_event(type: 'poll_message', id: 'poll-1'), _event(type: 'poll_vote', id: 'vote-1')]);

      final Map<String, dynamic> messages = sentBody['messages'] as Map<String, dynamic>;
      expect(messages['poll'], isA<List<dynamic>>());
      expect(messages['poll_vote'], isA<List<dynamic>>());
      expect((messages['poll'] as List<dynamic>).length, 1);
      expect((messages['poll_vote'] as List<dynamic>).length, 1);
      expect(((messages['poll'] as List<dynamic>).first as Map<String, dynamic>)['uuid'], 'poll-1');
      expect(((messages['poll_vote'] as List<dynamic>).first as Map<String, dynamic>)['uuid'], 'vote-1');
      expect(messages['poll'], isNot(isA<Map<String, dynamic>>()));
    });

    // PRD-CP-45 / PRD-152 — files.metadata.group batch node for file_group event
    test('places file_group event under files.metadata.group', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[_event(type: 'file_group', id: 'fg1', recipient: 'r1')]);

      final files = sentBody['files'] as Map<String, dynamic>;
      final metadata = files['metadata'] as Map<String, dynamic>;
      final groupList = metadata['group'] as List<dynamic>;
      expect(groupList.length, 1);
      final item = groupList.first as Map<String, dynamic>;
      expect(item['uuid'], 'fg1');
      expect(item['to'], 'r1');
      expect(item['type'], 'file_group');

      // attachment slot must remain empty
      expect((metadata['attachment'] as List).isEmpty, isTrue);
    });

    // PRD-CP-44 — chats.add batch node for chat_add event
    test('places chat_add event under chats.add', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[_event(type: 'chat_add', id: 'ca1', recipient: 'r1')]);

      final chats = sentBody['chats'] as Map<String, dynamic>;
      final addList = chats['add'] as List<dynamic>;
      expect(addList.length, 1);
      final item = addList.first as Map<String, dynamic>;
      expect(item['uuid'], 'ca1');
      expect(item['to'], 'r1');
      expect(item['type'], 'chat_add');

      // Other chats slots remain empty
      expect((chats['settings'] as List).isEmpty, isTrue);
      expect((chats['events'] as List).isEmpty, isTrue);
    });

    // PRD-98 — messages.consumed batch node for the view-once consume event.
    test('places message_consumed event under messages.consumed', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'message_consumed', id: 'mc1', recipient: 'r1')]);

      // Regression: before the skeleton had a 'consumed' node this threw
      // StateError('Batch node "messages.consumed" is not in batch schema')
      // and the event never left the device.
      expect(result.success, isTrue);
      final messages = sentBody['messages'] as Map<String, dynamic>;
      final consumedList = messages['consumed'] as List<dynamic>;
      expect(consumedList.length, 1);
      final item = consumedList.first as Map<String, dynamic>;
      expect(item['uuid'], 'mc1');
      expect(item['to'], 'r1');
      expect(item['type'], 'message_consumed');

      // Sibling slots stay empty.
      expect((messages['react'] as List).isEmpty, isTrue);
      expect((messages['send'] as List).isEmpty, isTrue);
    });

    // PRD-203 — messages.session_heal batch node for session_heal event
    test('places session_heal event under messages.session_heal', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[_event(type: 'session_heal', id: 'sh1', recipient: 'r1')]);

      final Map<String, dynamic> messages = sentBody['messages'] as Map<String, dynamic>;
      final List<dynamic> healList = messages['session_heal'] as List<dynamic>;
      expect(healList.length, 1);
      final Map<String, dynamic> item = healList.first as Map<String, dynamic>;
      expect(item['uuid'], 'sh1');
      expect(item['to'], 'r1');
      expect(item['type'], 'session_heal');
    });

    // PRD-167A — messages.sos_activated / messages.sos_cancelled batch nodes.
    test('places sos_activated and sos_cancelled under messages.sos_*', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'sos_activated', id: 'sos-a1', recipient: 'r1'),
        _event(type: 'sos_cancelled', id: 'sos-c1', recipient: 'r1'),
      ]);

      // Regression: before PRD-167A skeleton nodes existed, batch send threw
      // StateError('Batch node "messages.sos_activated" is not in batch schema')
      // and SOS alerts never left the device.
      expect(result.success, isTrue);
      final Map<String, dynamic> messages = sentBody['messages'] as Map<String, dynamic>;

      final List<dynamic> activatedList = messages['sos_activated'] as List<dynamic>;
      expect(activatedList.length, 1);
      final Map<String, dynamic> activated = activatedList.first as Map<String, dynamic>;
      expect(activated['uuid'], 'sos-a1');
      expect(activated['to'], 'r1');
      expect(activated['type'], 'sos_activated');

      final List<dynamic> cancelledList = messages['sos_cancelled'] as List<dynamic>;
      expect(cancelledList.length, 1);
      final Map<String, dynamic> cancelled = cancelledList.first as Map<String, dynamic>;
      expect(cancelled['uuid'], 'sos-c1');
      expect(cancelled['to'], 'r1');
      expect(cancelled['type'], 'sos_cancelled');
    });

    test('places call_recording_started and call_recording_stopped under calls.recording.*', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'call_recording_started', id: 'rec-s1', recipient: 'r1'),
        _event(type: 'end_call', id: 'end-1', recipient: 'r1'),
        _event(type: 'call_recording_stopped', id: 'rec-e1', recipient: 'r1'),
      ]);

      // Regression (AM-4322): without the `calls.recording` skeleton the send threw
      // StateError('Batch node "calls.recording.started" is not in batch schema'),
      // failed the whole batch (the end_call beside it included), and the peer
      // never saw the "is recording" notice.
      expect(result.success, isTrue);
      final Map<String, dynamic> calls = sentBody['calls'] as Map<String, dynamic>;
      final Map<String, dynamic> recording = calls['recording'] as Map<String, dynamic>;
      for (final (String node, String id, String type) in <(String, String, String)>[
        ('started', 'rec-s1', 'call_recording_started'),
        ('stopped', 'rec-e1', 'call_recording_stopped'),
      ]) {
        final List<dynamic> list = recording[node] as List<dynamic>;
        expect(list.length, 1, reason: 'calls.recording.$node');
        final Map<String, dynamic> item = list.first as Map<String, dynamic>;
        expect(item['uuid'], id);
        expect(item['to'], 'r1');
        expect(item['type'], type);
      }
      final List<dynamic> ends = calls['end'] as List<dynamic>;
      expect(ends.map((dynamic e) => (e as Map<String, dynamic>)['uuid']), <String>['end-1']);
    });

    test('places scheduled_call_delivery under calls.scheduled.delivery', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'scheduled_call_delivery', id: 'sched-1', recipient: 'r1'),
        _event(type: 'end_call', id: 'end-1', recipient: 'r1'),
      ]);

      // Regression (AM-4950): without the `calls.scheduled` skeleton the send threw
      // StateError('Batch node "calls.scheduled.delivery" is not in batch schema') and
      // failed the whole batch (the end_call beside it included).
      expect(result.success, isTrue);
      final Map<String, dynamic> calls = sentBody['calls'] as Map<String, dynamic>;
      final Map<String, dynamic> scheduled = calls['scheduled'] as Map<String, dynamic>;
      final List<dynamic> list = scheduled['delivery'] as List<dynamic>;
      expect(list.length, 1);
      final Map<String, dynamic> item = list.first as Map<String, dynamic>;
      expect(item['uuid'], 'sched-1');
      expect(item['to'], 'r1');
      expect(item['type'], 'scheduled_call_delivery');
      final List<dynamic> ends = calls['end'] as List<dynamic>;
      expect(ends.map((dynamic e) => (e as Map<String, dynamic>)['uuid']), <String>['end-1']);
    });

    test('batches group log events into their own groups nodes', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'group_log_upgraded', id: 'glu-1', recipient: 'r1'),
        _event(type: 'group_log_key', id: 'glk-1', recipient: 'r1'),
        _event(type: 'group_log_head', id: 'glh-1', recipient: 'r1'),
      ]);

      // Regression (AM-3531): without the `groups` skeleton the send threw
      // StateError('Batch node "groups.log_upgraded" is not in batch schema')
      // and members of a new log group never received the upgrade.
      expect(result.success, isTrue);
      final Map<String, dynamic> groups = sentBody['groups'] as Map<String, dynamic>;
      for (final (String node, String id, String type) in <(String, String, String)>[
        ('log_upgraded', 'glu-1', 'group_log_upgraded'),
        ('log_key', 'glk-1', 'group_log_key'),
        ('log_head', 'glh-1', 'group_log_head'),
      ]) {
        final List<dynamic> items = groups[node] as List<dynamic>;
        expect(items.length, 1, reason: node);
        final Map<String, dynamic> item = items.first as Map<String, dynamic>;
        expect(item['uuid'], id);
        expect(item['to'], 'r1');
        expect(item['type'], type);
      }
    });

    test('adds metadata fields when present', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[
        _event(
          type: 'direct_message',
          id: 'm1',
          metadata: const <String, dynamic>{'isVideo': true, 'chatId': 'chat-1', 'callMessageId': 'cmid-1', 'pushCollapseKey': 'abc123'},
        ),
      ]);

      final item = ((sentBody['messages'] as Map<String, dynamic>)['send'] as List).single as Map<String, dynamic>;
      expect(item['is_video'], isTrue);
      expect(item['into'], 'chat-1');
      // PRD-153K — the call id rides unencrypted as `message_id` (backend reads
      // it from the batch, echoes it back as a separate `messageId` push field).
      expect(item['message_id'], 'cmid-1');
      // AM-2478 — the sender's opaque push collapse hint, forwarded verbatim.
      expect(item['push_collapse_key'], 'abc123');
    });

    test('omits push_collapse_key when metadata has none', () async {
      // AM-2478 sequencing — a send that says nothing about collapsing must
      // leave the field off entirely, so the server keeps its own historical
      // collapse behaviour rather than seeing an empty hint.
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'direct_message', id: 'm3', metadata: const <String, dynamic>{'chatId': 'chat-1'}),
      ]);

      final item = ((sentBody['messages'] as Map<String, dynamic>)['send'] as List).single as Map<String, dynamic>;
      expect(item.containsKey('push_collapse_key'), isFalse);
    });

    test('omits message_id when metadata has none', () async {
      late Map<String, dynamic> sentBody;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm2')]);

      final item = ((sentBody['messages'] as Map<String, dynamic>)['send'] as List).single as Map<String, dynamic>;
      expect(item.containsKey('message_id'), isFalse);
    });

    test('maps HTTP 2xx response into BatchResult', () async {
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            expect(uri.toString(), 'https://example.test/v3/messages/batch');
            expect(headers['content-type'], 'application/json');
            expect(headers['accept'], 'application/json');
            expect(headers['authorization'], 'Bearer token');
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":999}');
          },
          headersProvider: () => <String, String>{'authorization': 'Bearer token'},
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'direct_message', id: 'm1', recipient: 'r1'),
        _event(type: 'direct_message', id: 'm2', recipient: 'r1'),
        _event(type: 'direct_message', id: 'm3', recipient: 'r2'),
      ]);

      expect(result.success, isTrue);
      expect(result.serverTimestamp, 999);
      expect(result.recipientResults.length, 2);
      expect(result.recipientResults.map((e) => e.recipientAddr).toSet(), <String>{'r1', 'r2'});
      expect(result.recipientResults.every((e) => e.isOnline), isTrue);
    });

    test('falls back to nowMs when timestamp is missing', () async {
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          nowMs: () => 4242,
          post: ({required uri, required headers, required body, required timeout}) async {
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true}');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1')]);

      expect(result.success, isTrue);
      expect(result.serverTimestamp, 4242);
    });

    test('returns failed BatchResult on non-2xx response', () async {
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            return const HttpBatchPostResponse(statusCode: 500, body: '{"success":false}');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1')]);

      expect(result.success, isFalse);
      expect(result.error, contains('HTTP 500'));
    });

    test('returns failed BatchResult on invalid json payload', () async {
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            return const HttpBatchPostResponse(statusCode: 200, body: 'not-json');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1')]);

      expect(result.success, isFalse);
      expect(result.error, isNotNull);
    });

    test('returns failed BatchResult on timeout exception', () async {
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) {
            throw TimeoutException('timed out');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1')]);

      expect(result.success, isFalse);
      expect(result.error, 'Batch request timed out');
    });

    test('returns failed BatchResult when event batchNode is empty', () async {
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true}');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'message_reaction_ack', id: 'ack-1')]);

      expect(result.success, isFalse);
      expect(result.error, contains('empty batchNode'));
    });

    // ── PRD-CP-41 §B7 — _extractTimestamp from response coercions ────

    test('PRD-CP-41 B7: server timestamp parses from numeric string', () async {
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":"123456"}');
          },
        ),
      );

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1')]);
      expect(result.serverTimestamp, 123456);
    });

    test('PRD-CP-41 B7: server timestamp parses from double via round()', () async {
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":99.7}');
          },
        ),
      );

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1')]);
      expect(result.serverTimestamp, 100);
    });

    test('PRD-CP-41 B7: server timestamp falls back to nowMs when string is unparseable', () async {
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          nowMs: () => 7777,
          post: ({required uri, required headers, required body, required timeout}) async {
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":"not-a-number"}');
          },
        ),
      );

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1')]);
      expect(result.serverTimestamp, 7777);
    });

    // ── PRD-CP-41 §B8 — explicit success:false with HTTP 200 ─────────

    test('PRD-CP-41 B8: HTTP 200 + explicit success:false yields success=false BatchResult', () async {
      // The server sometimes returns 200 + a structured body with
      // success=false (validation rejected the whole batch). The
      // transport must surface success=false and still parse
      // per-event events if present.
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":false,"timestamp":1000,"events":{"m1":"rejected"}}');
          },
        ),
      );

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1')]);

      expect(result.success, isFalse);
      expect(result.serverTimestamp, 1000);
      expect(result.eventResults, hasLength(1));
      expect(result.eventResults.single.disposition, EventDisposition.rejected);
    });

    // ── PRD-CP-41 §B9 — mixed dispositions in a single batch ─────────

    test('PRD-CP-41 B9: mixed disposition rows produce correct eventResults shape', () async {
      // One batch combines: accepted needsAck (sent), accepted noAck
      // (deliveredNoAck), rejected, and a row with no disposition
      // (sent implicitly). The transport must surface every row in
      // eventResults so the OutboundPipe can route per-event.
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            return const HttpBatchPostResponse(
              statusCode: 200,
              body:
                  '{"success":true,"timestamp":2000,'
                  '"events":{"need-ack":"accepted","no-ack":"accepted","reject-me":"rejected"}}',
            );
          },
        ),
      );

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'direct_message', id: 'need-ack'),
        _event(type: 'message_reaction', id: 'no-ack'),
        _event(type: 'direct_message', id: 'reject-me'),
        _event(type: 'direct_message', id: 'no-disposition-row'),
      ]);

      expect(result.success, isTrue);
      // Server returned 3 events; the no-disposition row simply has
      // no entry in eventResults.
      expect(result.eventResults, hasLength(3));

      final Map<String, EventDisposition> byId = <String, EventDisposition>{
        for (final EventResult er in result.eventResults) er.eventId: er.disposition,
      };
      expect(byId['need-ack'], EventDisposition.accepted);
      expect(byId['no-ack'], EventDisposition.accepted);
      expect(byId['reject-me'], EventDisposition.rejected);
      expect(byId.containsKey('no-disposition-row'), isFalse);
    });

    // ── PRD-CP-41 §A10 — unknown wire value rejection ────────────────

    test('PRD-CP-41 A10: unknown wire value causes failed BatchResult with descriptive error', () async {
      // The transport must reject envelopes whose wire value is not
      // in the supplied registry — silently dropping them would lose
      // the event from the outbound batch shape.
      bool postCalled = false;
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required uri, required headers, required body, required timeout}) async {
            postCalled = true;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true}');
          },
        ),
      );

      final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'totally_unregistered_wire_value', id: 'bogus-1'),
      ]);

      expect(postCalled, isFalse, reason: 'request must not be sent when an envelope is unsupported');
      expect(result.success, isFalse);
      expect(result.error, contains('Unsupported event type'));
    });

    group('response events field parsing', () {
      test('parses mixed accepted/rejected events', () async {
        final transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            post: ({required uri, required headers, required body, required timeout}) async {
              return const HttpBatchPostResponse(
                statusCode: 200,
                body:
                    '{"success":true,"timestamp":100,'
                    '"events":{"m1":"accepted","m2":"rejected"},'
                    '"data":{"r1":true}}',
              );
            },
          ),
        );

        final result = await transport.sendBatch(<OutboundEnvelope>[
          _event(type: 'direct_message', id: 'm1', recipient: 'r1'),
          _event(type: 'direct_message', id: 'm2', recipient: 'r1'),
        ]);

        expect(result.success, isTrue);
        expect(result.eventResults.length, 2);

        final m1 = result.eventResults.firstWhere((e) => e.eventId == 'm1');
        final m2 = result.eventResults.firstWhere((e) => e.eventId == 'm2');
        expect(m1.disposition, EventDisposition.accepted);
        expect(m2.disposition, EventDisposition.rejected);
      });

      test('returns empty eventResults when events field is missing', () async {
        final transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            post: ({required uri, required headers, required body, required timeout}) async {
              return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":100}');
            },
          ),
        );

        final result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1')]);

        expect(result.success, isTrue);
        expect(result.eventResults, isEmpty);
      });

      test('maps unknown disposition values to EventDisposition.unknown', () async {
        final transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            post: ({required uri, required headers, required body, required timeout}) async {
              return const HttpBatchPostResponse(
                statusCode: 200,
                body:
                    '{"success":true,"timestamp":100,'
                    '"events":{"m1":"rate_limited","m2":42}}',
              );
            },
          ),
        );

        final result = await transport.sendBatch(<OutboundEnvelope>[
          _event(type: 'direct_message', id: 'm1'),
          _event(type: 'direct_message', id: 'm2'),
        ]);

        expect(result.eventResults.length, 2);
        expect(result.eventResults.every((e) => e.disposition == EventDisposition.unknown), isTrue);
      });
    });

    group('response data field parsing', () {
      test('recipients are always online (server buffers for offline)', () async {
        final transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            post: ({required uri, required headers, required body, required timeout}) async {
              return const HttpBatchPostResponse(
                statusCode: 200,
                body:
                    '{"success":true,"timestamp":100,'
                    '"data":{"r1":true,"r2":false}}',
              );
            },
          ),
        );

        final result = await transport.sendBatch(<OutboundEnvelope>[
          _event(type: 'direct_message', id: 'm1', recipient: 'r1'),
          _event(type: 'direct_message', id: 'm2', recipient: 'r2'),
        ]);

        expect(result.recipientResults.length, 2);
        expect(result.recipientResults.every((r) => r.isOnline), isTrue);
      });

      test('populates responseData from data field', () async {
        final transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            post: ({required uri, required headers, required body, required timeout}) async {
              return const HttpBatchPostResponse(
                statusCode: 200,
                body:
                    '{"success":true,"timestamp":100,'
                    '"data":{"r1":true,"r2":false}}',
              );
            },
          ),
        );

        final result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1', recipient: 'r1')]);

        expect(result.responseData, isNotNull);
        expect(result.responseData!['r1'], isTrue);
        expect(result.responseData!['r2'], isFalse);
      });

      test('responseData is null when data field is not a map', () async {
        final transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            post: ({required uri, required headers, required body, required timeout}) async {
              return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":100,"data":"invalid"}');
            },
          ),
        );

        final result = await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'm1', recipient: 'r1')]);

        expect(result.responseData, isNull);
        expect(result.recipientResults.first.isOnline, isTrue);
      });
    });

    // ── PRD-CP-42 — `/api/v3/batch` server contract enforcement ─────────
    group('PRD-CP-42: server contract enforcement', () {
      test('config defaults match server contract limits', () {
        final HttpBatchOutboundTransportConfig config = HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
        );
        expect(config.maxEventsPerBatch, kBatchApiMaxEvents);
        expect(config.maxInnerPayloadChars, kBatchApiMaxInnerPayloadChars);
      });

      test('config rejects non-positive limits', () {
        expect(
          () => HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            maxEventsPerBatch: 0,
          ),
          throwsA(isA<AssertionError>()),
        );
        expect(
          () => HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            maxInnerPayloadChars: 0,
          ),
          throwsA(isA<AssertionError>()),
        );
      });

      test('payload at exact 16000 boundary is sent', () async {
        late Map<String, dynamic> sentBody;
        var postCalled = false;
        final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            post: ({required uri, required headers, required body, required timeout}) async {
              postCalled = true;
              sentBody = jsonDecode(body) as Map<String, dynamic>;
              return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1}');
            },
          ),
        );

        final OutboundEnvelope envelope = _eventWithPayload(
          type: 'direct_message',
          id: 'm-boundary',
          recipient: 'r1',
          encodedPayload: 'a' * kBatchApiMaxInnerPayloadChars,
        );

        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[envelope]);

        expect(postCalled, isTrue);
        expect(result.success, isTrue);
        expect(result.eventResults, isEmpty);
        final List<dynamic> sent = (sentBody['messages'] as Map<String, dynamic>)['send'] as List<dynamic>;
        expect(sent.length, 1);
      });

      test('single oversize-payload event: no HTTP call, success=true with synthetic reject', () async {
        var postCalled = false;
        final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            nowMs: () => 7777,
            post: ({required uri, required headers, required body, required timeout}) async {
              postCalled = true;
              return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true}');
            },
          ),
        );

        final OutboundEnvelope envelope = _eventWithPayload(
          type: 'direct_message',
          id: 'm-too-big',
          recipient: 'r1',
          encodedPayload: 'x' * (kBatchApiMaxInnerPayloadChars + 1),
        );

        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[envelope]);

        expect(postCalled, isFalse, reason: 'transport must not contact server when nothing valid remains');
        expect(result.success, isTrue);
        expect(result.serverTimestamp, 7777, reason: 'short-circuit path uses nowMs() for the timestamp');
        expect(result.recipientResults, isEmpty);
        expect(result.responseData, isNull);
        expect(result.eventResults.length, 1);
        expect(result.eventResults.first.eventId, 'm-too-big');
        expect(result.eventResults.first.disposition, EventDisposition.rejected);
      });

      test('mixed batch: HTTP body excludes oversize payload, recipientResults excludes oversize-only addr', () async {
        late Map<String, dynamic> sentBody;
        final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            post: ({required uri, required headers, required body, required timeout}) async {
              sentBody = jsonDecode(body) as Map<String, dynamic>;
              return const HttpBatchPostResponse(
                statusCode: 200,
                body: '{"success":true,"timestamp":222,"events":{"m-ok":"accepted"},"data":{"r1":true}}',
              );
            },
          ),
        );

        final OutboundEnvelope valid = _eventWithPayload(type: 'direct_message', id: 'm-ok', recipient: 'r1', encodedPayload: 'fits');
        final OutboundEnvelope oversize = _eventWithPayload(
          type: 'direct_message',
          id: 'm-too-big',
          recipient: 'r2-only-too-big',
          encodedPayload: 'y' * (kBatchApiMaxInnerPayloadChars + 1),
        );

        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[valid, oversize]);

        expect(result.success, isTrue);
        expect(result.serverTimestamp, 222);

        final List<dynamic> sent = (sentBody['messages'] as Map<String, dynamic>)['send'] as List<dynamic>;
        expect(sent.length, 1, reason: 'only the valid event must be on the wire');
        expect((sent.single as Map<String, dynamic>)['uuid'], 'm-ok');
        for (final dynamic item in sent) {
          expect((item as Map<String, dynamic>)['uuid'], isNot('m-too-big'));
        }

        expect(result.recipientResults.length, 1);
        expect(result.recipientResults.single.recipientAddr, 'r1');

        expect(result.eventResults.length, 2);
        final EventResult forValid = result.eventResults.firstWhere((EventResult e) => e.eventId == 'm-ok');
        final EventResult forOversize = result.eventResults.firstWhere((EventResult e) => e.eventId == 'm-too-big');
        expect(forValid.disposition, EventDisposition.accepted);
        expect(forOversize.disposition, EventDisposition.rejected);
      });

      test('exceeding maxEventsPerBatch refuses without HTTP call', () async {
        var postCalled = false;
        final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            maxEventsPerBatch: 3,
            post: ({required uri, required headers, required body, required timeout}) async {
              postCalled = true;
              return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true}');
            },
          ),
        );

        final List<OutboundEnvelope> events = <OutboundEnvelope>[for (int i = 0; i < 4; i++) _event(type: 'direct_message', id: 'm$i')];

        final BatchResult result = await transport.sendBatch(events);

        expect(postCalled, isFalse);
        expect(result.success, isFalse);
        expect(result.error, contains('maxEventsPerBatch'));
        expect(result.error, contains('4 > 3'));
      });

      test('custom maxInnerPayloadChars override is honoured', () async {
        var postCalled = false;
        final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            maxInnerPayloadChars: 8,
            post: ({required uri, required headers, required body, required timeout}) async {
              postCalled = true;
              return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true}');
            },
          ),
        );

        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
          _eventWithPayload(type: 'direct_message', id: 'short', recipient: 'r1', encodedPayload: '12345678'),
          _eventWithPayload(type: 'direct_message', id: 'long', recipient: 'r2', encodedPayload: '123456789'),
        ]);

        expect(postCalled, isTrue, reason: 'one event still fits, so HTTP call must happen');
        expect(result.success, isTrue);
        expect(
          result.eventResults
              .where((EventResult e) => e.disposition == EventDisposition.rejected)
              .map((EventResult e) => e.eventId)
              .toList(),
          <String>['long'],
        );
        expect(result.recipientResults.length, 1);
        expect(result.recipientResults.single.recipientAddr, 'r1');
      });

      test('all-oversize batch returns no recipientResults and no responseData', () async {
        final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            nowMs: () => 555,
            post: ({required uri, required headers, required body, required timeout}) async {
              throw StateError('post must not be called when nothing valid remains');
            },
          ),
        );

        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
          _eventWithPayload(type: 'direct_message', id: 'a', recipient: 'r1', encodedPayload: 'a' * (kBatchApiMaxInnerPayloadChars + 1)),
          _eventWithPayload(type: 'direct_message', id: 'b', recipient: 'r2', encodedPayload: 'b' * (kBatchApiMaxInnerPayloadChars + 1)),
        ]);

        expect(result.success, isTrue);
        expect(result.serverTimestamp, 555);
        expect(result.recipientResults, isEmpty);
        expect(result.responseData, isNull);
        expect(result.eventResults.length, 2);
        expect(result.eventResults.every((EventResult e) => e.disposition == EventDisposition.rejected), isTrue);
      });

      test('non-2xx HTTP response still carries local rejects through eventResults', () async {
        final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            post: ({required uri, required headers, required body, required timeout}) async {
              return const HttpBatchPostResponse(statusCode: 503, body: '');
            },
          ),
        );

        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[
          _eventWithPayload(type: 'direct_message', id: 'ok', recipient: 'r1', encodedPayload: 'ok'),
          _eventWithPayload(
            type: 'direct_message',
            id: 'too-big',
            recipient: 'r2',
            encodedPayload: 'z' * (kBatchApiMaxInnerPayloadChars + 1),
          ),
        ]);

        expect(result.success, isFalse);
        expect(result.error, contains('HTTP 503'));
        expect(result.eventResults.length, 1);
        expect(result.eventResults.single.eventId, 'too-big');
        expect(result.eventResults.single.disposition, EventDisposition.rejected);
      });
    });
  });

  group('AM-3697 — total request body limit', () {
    HttpBatchOutboundTransport transportWith({required int maxBodyBytes, required List<String> bodies, int Function(int call)? statusFor}) {
      return HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          maxBodyBytes: maxBodyBytes,
          post: ({required uri, required headers, required body, required timeout}) async {
            bodies.add(body);
            final int status = statusFor?.call(bodies.length) ?? 200;
            return HttpBatchPostResponse(statusCode: status, body: status == 200 ? '{"success":true,"timestamp":1}' : '{"success":false}');
          },
        ),
      );
    }

    List<OutboundEnvelope> events(int count, {int payloadChars = 1000}) => <OutboundEnvelope>[
      for (int i = 0; i < count; i++)
        _eventWithPayload(type: 'direct_message', id: 'e$i', recipient: 'r1', encodedPayload: 'p' * payloadChars),
    ];

    List<String> sentIds(String body) => <String>[
      for (final dynamic item in ((jsonDecode(body) as Map<String, dynamic>)['messages'] as Map<String, dynamic>)['send'] as List<dynamic>)
        (item as Map<String, dynamic>)['uuid'] as String,
    ];

    test('defaults to the 4 MiB server limit', () {
      final HttpBatchOutboundTransportConfig config = HttpBatchOutboundTransportConfig(
        endpoint: Uri.parse('https://example.test/v3/messages/batch'),
        registry: kTestEventTypeRegistry,
      );
      expect(kBatchApiMaxBodyBytes, 4 * 1024 * 1024);
      expect(config.maxBodyBytes, kBatchApiMaxBodyBytes);
    });

    test('rejects a non-positive limit', () {
      expect(
        () => HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          maxBodyBytes: 0,
        ),
        throwsA(isA<AssertionError>()),
      );
    });

    test('a full legal batch (150 x 16,000 chars) fits the default limit in one POST', () async {
      final List<String> bodies = <String>[];
      final BatchResult result = await transportWith(
        maxBodyBytes: kBatchApiMaxBodyBytes,
        bodies: bodies,
      ).sendBatch(events(kBatchApiMaxEvents, payloadChars: kBatchApiMaxInnerPayloadChars));

      expect(bodies, hasLength(1));
      expect(sentIds(bodies.single), hasLength(kBatchApiMaxEvents));
      expect(result.success, isTrue);
      expect(result.deferredEventIds, isEmpty);
    });

    test('sends the in-order prefix that fits and defers the rest', () async {
      final List<String> bodies = <String>[];
      final BatchResult result = await transportWith(maxBodyBytes: 5000, bodies: bodies).sendBatch(events(10));

      expect(bodies, hasLength(1));
      expect(utf8.encode(bodies.single).length, lessThanOrEqualTo(5000));
      final List<String> sent = sentIds(bodies.single);
      expect(sent, isNotEmpty);
      expect(sent, <String>[for (int i = 0; i < sent.length; i++) 'e$i']);
      expect(result.success, isTrue);
      expect(result.deferredEventIds, <String>{for (int i = sent.length; i < 10; i++) 'e$i'});
    });

    test('measures UTF-8 bytes, not String.length', () async {
      final List<String> bodies = <String>[];
      // 1,000 chars of a 3-byte character: 3,000 bytes each on the wire.
      final List<OutboundEnvelope> batch = <OutboundEnvelope>[
        for (int i = 0; i < 3; i++) _eventWithPayload(type: 'direct_message', id: 'u$i', recipient: 'r1', encodedPayload: '€' * 1000),
      ];
      final BatchResult result = await transportWith(maxBodyBytes: 6000, bodies: bodies).sendBatch(batch);

      expect(utf8.encode(bodies.single).length, lessThanOrEqualTo(6000));
      expect(sentIds(bodies.single), <String>['u0']);
      expect(result.deferredEventIds, <String>{'u1', 'u2'});
    });

    test('a first event that cannot fit even alone is rejected; the rest are deferred', () async {
      final List<String> bodies = <String>[];
      final BatchResult result = await transportWith(maxBodyBytes: 500, bodies: bodies).sendBatch(events(3));

      expect(bodies, isEmpty);
      expect(result.success, isTrue);
      final Map<String, EventDisposition> byId = <String, EventDisposition>{
        for (final EventResult r in result.eventResults) r.eventId: r.disposition,
      };
      expect(byId, <String, EventDisposition>{
        'e0': EventDisposition.rejected,
        'e1': EventDisposition.deferred,
        'e2': EventDisposition.deferred,
      });
    });

    test('deferred events ride along on a failed POST so they do not spend an attempt', () async {
      final List<String> bodies = <String>[];
      final BatchResult result = await transportWith(maxBodyBytes: 5000, bodies: bodies, statusFor: (_) => 503).sendBatch(events(10));

      expect(result.success, isFalse);
      expect(result.deferredEventIds, isNotEmpty);
      expect(result.deferredEventIds.intersection(sentIds(bodies.single).toSet()), isEmpty);
    });

    test('413 halves the limit and defers every sent event', () async {
      final List<String> bodies = <String>[];
      final HttpBatchOutboundTransport transport = transportWith(
        maxBodyBytes: kBatchApiMaxBodyBytes,
        bodies: bodies,
        statusFor: (int call) => call == 1 ? 413 : 200,
      );

      final BatchResult first = await transport.sendBatch(events(10));
      final int firstBytes = utf8.encode(bodies.single).length;

      expect(first.success, isFalse);
      expect(first.deferredEventIds, <String>{for (int i = 0; i < 10; i++) 'e$i'});
      expect(transport.effectiveMaxBodyBytes, firstBytes ~/ 2);

      final BatchResult second = await transport.sendBatch(events(10));
      expect(utf8.encode(bodies.last).length, lessThanOrEqualTo(firstBytes ~/ 2));
      expect(second.success, isTrue);
      expect(second.deferredEventIds, isNotEmpty);
    });

    test('413 on a single event rejects it instead of retrying the same body', () async {
      final List<String> bodies = <String>[];
      final HttpBatchOutboundTransport transport = transportWith(
        maxBodyBytes: kBatchApiMaxBodyBytes,
        bodies: bodies,
        statusFor: (_) => 413,
      );

      final BatchResult result = await transport.sendBatch(events(1));

      expect(result.success, isTrue);
      expect(result.eventResults.single.eventId, 'e0');
      expect(result.eventResults.single.disposition, EventDisposition.rejected);
      expect(result.eventResults.single.rawStatus, 'http_413');
      expect(transport.effectiveMaxBodyBytes, kBatchApiMaxBodyBytes);
    });

    group('a momentary event never changes what becomes of the others', () {
      List<OutboundEnvelope> signs(int count, {Map<String, dynamic> metadata = const <String, dynamic>{}}) => <OutboundEnvelope>[
        for (int i = 0; i < count; i++)
          OutboundEnvelope(
            eventId: 's$i',
            type: 'chat_typing',
            recipientAddr: 'r$i',
            encodedPayload: '{}',
            timestamp: 1000,
            metadata: metadata,
            momentary: true,
          ),
      ];

      /// How large the body of [count] such events is, alone.
      Future<int> bytesOf(int count) async {
        final List<String> bodies = <String>[];
        await transportWith(maxBodyBytes: kBatchApiMaxBodyBytes, bodies: bodies).sendBatch(events(count));
        return utf8.encode(bodies.single).length;
      }

      test('they go behind the others in one request', () async {
        final List<String> bodies = <String>[];
        final BatchResult result = await transportWith(
          maxBodyBytes: kBatchApiMaxBodyBytes,
          bodies: bodies,
        ).sendBatch(<OutboundEnvelope>[...signs(2), ...events(2)]);
        expect(bodies, hasLength(1));
        expect(bodies.single, allOf(contains('"s0"'), contains('"s1"')));
        expect(sentIds(bodies.single), <String>['e0', 'e1']);
        expect(result.success, isTrue);
        expect(result.eventResults, isEmpty);
      });

      test('one that fills the limit exactly goes, and they stay behind', () async {
        final List<String> bodies = <String>[];
        final int full = await bytesOf(1);
        final HttpBatchOutboundTransport transport = transportWith(maxBodyBytes: full, bodies: bodies);
        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[...events(1), ...signs(1)]);
        expect(bodies, hasLength(1));
        expect(sentIds(bodies.single), <String>['e0']);
        expect(result.success, isTrue);
        expect(result.eventResults.single.eventId, 's0');
        expect(result.eventResults.single.disposition, EventDisposition.deferred);
        expect(transport.effectiveMaxBodyBytes, full);
      });

      test('they go along only under half of the limit', () async {
        for (final (int limit, bool isThere) in <(int, bool)>[(2 * await bytesOf(3), false), (3 * await bytesOf(3), true)]) {
          final List<String> bodies = <String>[];
          await transportWith(maxBodyBytes: limit, bodies: bodies).sendBatch(<OutboundEnvelope>[...events(3), ...signs(1)]);
          expect(sentIds(bodies.single), <String>['e0', 'e1', 'e2']);
          expect(bodies.single.contains('"s0"'), isThere);
        }
      });

      test('413 with them: the others go again at once without them, and nothing is learned about the limit', () async {
        final List<String> bodies = <String>[];
        final HttpBatchOutboundTransport transport = transportWith(
          maxBodyBytes: kBatchApiMaxBodyBytes,
          bodies: bodies,
          statusFor: (int call) => call == 1 ? 413 : 200,
        );
        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[...events(2), ...signs(2)]);
        expect(bodies, hasLength(2));
        expect(bodies.first, contains('"s0"'));
        expect(bodies.last, isNot(contains('"s0"')));
        expect(sentIds(bodies.last), <String>['e0', 'e1']);
        expect(result.success, isTrue);
        expect(result.deferredEventIds, <String>{'s0', 's1'});
        expect(transport.effectiveMaxBodyBytes, kBatchApiMaxBodyBytes);
      });

      test('413 also without them: the limit is learned from the others alone', () async {
        final List<String> bodies = <String>[];
        final HttpBatchOutboundTransport transport = transportWith(
          maxBodyBytes: kBatchApiMaxBodyBytes,
          bodies: bodies,
          statusFor: (_) => 413,
        );
        final BatchResult result = await transport.sendBatch(<OutboundEnvelope>[...events(2), ...signs(2)]);
        expect(bodies, hasLength(2));
        expect(result.success, isFalse);
        expect(result.deferredEventIds, <String>{'e0', 'e1', 's0', 's1'});
        expect(transport.effectiveMaxBodyBytes, await bytesOf(2) ~/ 2);
      });

      test('413 for them alone is the end of them', () async {
        final List<String> bodies = <String>[];
        final HttpBatchOutboundTransport transport = transportWith(
          maxBodyBytes: kBatchApiMaxBodyBytes,
          bodies: bodies,
          statusFor: (_) => 413,
        );
        final BatchResult result = await transport.sendBatch(signs(2));
        expect(bodies, hasLength(1));
        expect(result.success, isTrue);
        expect(result.deferredEventIds, <String>{'s0', 's1'});
        expect(transport.effectiveMaxBodyBytes, kBatchApiMaxBodyBytes);
      });

      test('one that cannot be written into a body is left out', () async {
        final List<String> bodies = <String>[];
        final BatchResult result = await transportWith(maxBodyBytes: kBatchApiMaxBodyBytes, bodies: bodies).sendBatch(<OutboundEnvelope>[
          ...events(1),
          ...signs(1, metadata: <String, dynamic>{'chatId': DateTime(2026)}),
        ]);
        expect(sentIds(bodies.single), <String>['e0']);
        expect(result.success, isTrue);
        expect(result.deferredEventIds, <String>{'s0'});
      });

      test('they take only the places the others leave', () async {
        final List<String> bodies = <String>[];
        final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
          config: HttpBatchOutboundTransportConfig(
            endpoint: Uri.parse('https://example.test/v3/messages/batch'),
            registry: kTestEventTypeRegistry,
            maxEventsPerBatch: 2,
            post: ({required uri, required headers, required body, required timeout}) async {
              bodies.add(body);
              return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1}');
            },
          ),
        );
        final BatchResult full = await transport.sendBatch(<OutboundEnvelope>[...events(2), ...signs(1)]);
        expect(full.success, isTrue);
        expect(full.deferredEventIds, <String>{'s0'});
        final BatchResult room = await transport.sendBatch(<OutboundEnvelope>[...events(1), ...signs(3)]);
        expect(room.success, isTrue);
        expect(room.deferredEventIds, <String>{'s1', 's2'});
        expect(bodies, hasLength(2));
        expect(sentIds(bodies.last), <String>['e0']);
        expect(bodies.last, contains('"s0"'));
      });
    });
  });

  group('PRD-251C AM-1596 — a rejected event must not log its envelope', () {
    // This line is `warn` and LogSlot.commPipeOutbound defaults to `info`, so
    // unlike the debug envelope dumps elsewhere in this file it was NEVER
    // filtered in a store build. The `payload` field is ciphertext and was
    // already ends-masked by the host redactor, but `to` (peer registration
    // id), `into` (chatId), `message_id` and `type` are metadata — and for
    // PRD-251's threat model, a metadata observer, that IS the payload.
    test('logs a payload size, not the envelope', () async {
      late String sentBody;
      final logs = <String>[];
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          onLog: (LogLevel _, String msg) => logs.add(msg),
          post: ({required uri, required headers, required body, required timeout}) async {
            sentBody = body;
            return const HttpBatchPostResponse(
              statusCode: 200,
              body: '{"success":false,"timestamp":1000,"events":{"leaky-id":"rejected"}}',
            );
          },
        ),
      );

      // The metadata is populated on purpose: `chatId` and `callMessageId` are
      // the two fields `_toPayload` turns into `into` and `message_id`, so the
      // exclusions below are testing against values that really do exist on
      // the envelope this line is built from. Asserting the absence of a value
      // no fixture carries is not a guard.
      await transport.sendBatch(<OutboundEnvelope>[
        _event(
          type: 'direct_message',
          id: 'leaky-id',
          recipient: 'peer-registration-90210',
          metadata: const <String, dynamic>{'chatId': 'leaky-chat-31337', 'callMessageId': 'leaky-call-msg-42'},
        ),
      ]);

      final rejected = logs.singleWhere((String l) => l.startsWith('event rejected by server'));
      expect(rejected, contains('payloadSize='));
      for (final value in ['encoded-leaky-id', 'peer-registration-90210', 'leaky-chat-31337', 'leaky-call-msg-42']) {
        expect(sentBody, contains(value));
        expect(logs.join(), isNot(contains(value)));
      }
    });
  });

  group('AM-1936 — a rejected event must be diagnosable', () {
    // Correlate sends by their wire ID without disclosing the recipient.
    Future<List<String>> logsForResponse(String responseBody, {String recipient = 'peer-registration-90210'}) async {
      final logs = <String>[];
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          onLog: (LogLevel _, String msg) => logs.add(msg),
          post: ({required uri, required headers, required body, required timeout}) async {
            return HttpBatchPostResponse(statusCode: 200, body: responseBody);
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[_event(type: 'direct_message', id: 'u557', recipient: recipient)]);

      return logs;
    }

    test('names the event and its kind, and says the server sent no reason', () async {
      final logs = await logsForResponse('{"success":false,"timestamp":1000,"events":{"u557":"rejected"}}');

      final rejected = logs.singleWhere((String l) => l.startsWith('event rejected by server'));

      expect(rejected, contains('eventId=u557'));
      expect(rejected, contains('eventName=direct_message'), reason: 'which kind of send died');
      expect(rejected, isNot(contains('peer-registration-90210')), reason: 'only the wire ID is needed to join a rejection to its send');
      // This is what today's backend actually sends: a bare `"rejected"` with
      // no reason anywhere in the body. The line has to SAY that, otherwise a
      // triager cannot tell "the server explained nothing" from "the client
      // dropped the explanation" — and that ambiguity is what AM-1936 is.
      expect(rejected, contains('serverReason=<not-sent-by-server>'));
      // `serverStatus=` would read as a server-reported fact while being a
      // tautology: `disposition == rejected` holds only when the raw value was
      // exactly `rejected`, so the field could never print anything else.
      // Same for `httpStatus=`, which is always 2xx on this branch.
      expect(rejected, isNot(contains('serverStatus=')), reason: 'a constant must not masquerade as a server-reported fact');
      expect(rejected, isNot(contains('httpStatus=')), reason: 'the non-2xx path logs its own status; here it is always 2xx');
    });

    test('carries the server reason when the response attaches one', () async {
      final logs = await logsForResponse(
        '{"success":false,"timestamp":1000,"events":{"u557":{"status":"rejected","reason":"unknown_recipient_device"}}}',
      );

      final rejected = logs.singleWhere((String l) => l.startsWith('event rejected by server'));

      expect(rejected, contains('serverReason=unknown_recipient_device'));
      expect(rejected, isNot(contains('<not-sent-by-server>')), reason: 'a real reason must replace the absence marker');
    });

    test('indicates a batch-level message without quoting it', () async {
      final logs = await logsForResponse(
        '{"success":false,"timestamp":1000,"message":"sender is rate limited","events":{"u557":"rejected"}}',
      );

      final rejected = logs.singleWhere((String l) => l.startsWith('event rejected by server'));

      expect(rejected, contains('serverMessage=<redacted>'));
      expect(logs.join(), isNot(contains('sender is rate limited')));
    });

    test('does not echo arbitrary reasons or unrecognised status text', () async {
      final logs = await logsForResponse(
        '{"success":false,"timestamp":1000,"events":{"u557":{"status":"private-status","reason":"private-reason"}}}',
      );
      expect(logs.join(), contains('serverReason=<redacted>'));
      expect(logs.join(), contains('serverStatus=<redacted>'));
      expect(logs.join(), isNot(contains('private-')));
    });

    // The worst case in the whole ticket. `throttled` is not `rejected`, so
    // `OutboundPipe` takes the success branch and advances the event to
    // sent/deliveredNoAck: the message shows as sent and the server never
    // accepted it. Before AM-1936 the raw value was discarded at parse time
    // and the only line mentioning the event was the `batch parsed:` summary,
    // emitted at `debug` and therefore filtered out of a store build by the
    // `commPipeOutbound` slot's `info` default. Net result in an export:
    // nothing. It must be a `warn` line that quotes what the server said.
    test('warns, at warn level, when the server disposition is not recognised', () async {
      final logs = <({LogLevel level, String message})>[];
      final transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/messages/batch'),
          registry: kTestEventTypeRegistry,
          onLog: (LogLevel level, String msg) => logs.add((level: level, message: msg)),
          post: ({required uri, required headers, required body, required timeout}) async {
            // `success:true` on purpose: it puts the `batch parsed:` summary at
            // `debug`, reproducing the production silence exactly.
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1000,"events":{"u557":"rate_limited"}}');
          },
        ),
      );

      final result = await transport.sendBatch(<OutboundEnvelope>[
        _event(type: 'direct_message', id: 'u557', recipient: 'peer-registration-90210'),
      ]);

      expect(result.eventResults.single.disposition, EventDisposition.unknown);
      expect(result.eventResults.single.rawStatus, 'rate_limited');
      expect(result.eventResults.single.reason, isNull);

      // Scoped to `warn` deliberately: a `debug` line does not survive the
      // slot's `info` default, so proving the level is part of proving the
      // export is no longer empty.
      final warnings = logs.where((l) => l.level == LogLevel.warn).map((l) => l.message).toList();
      final unrecognised = warnings.singleWhere((String l) => l.startsWith('event disposition not recognised'));

      expect(unrecognised, contains('serverStatus=rate_limited'), reason: 'quote what the server said; the enum threw it away');
      expect(unrecognised, contains('eventId=u557'));
      expect(unrecognised, contains('eventName=direct_message'));
      expect(
        unrecognised,
        isNot(contains('peer-registration-90210')),
        reason: 'same as the reject line: joined to `outbound:` by eventId, never by repeating the addr',
      );
      // The line has to admit the event was NOT failed, because that is the
      // part a triager cannot deduce from the export.
      expect(unrecognised, contains('advances as sent'));
      // And it must not be mistaken for a rejection when grepping.
      expect(warnings.where((String l) => l.startsWith('event rejected by server')), isEmpty);
    });
  });
}

OutboundEnvelope _event({
  required String type,
  required String id,
  String recipient = 'r1',
  Map<String, dynamic> metadata = const <String, dynamic>{},
}) {
  return OutboundEnvelope(
    eventId: id,
    type: type,
    recipientAddr: recipient,
    encodedPayload: 'encoded-$id',
    timestamp: 1700000000,
    metadata: metadata,
  );
}

OutboundEnvelope _eventWithPayload({
  required String type,
  required String id,
  required String recipient,
  required String encodedPayload,
  Map<String, dynamic> metadata = const <String, dynamic>{},
}) {
  return OutboundEnvelope(
    eventId: id,
    type: type,
    recipientAddr: recipient,
    encodedPayload: encodedPayload,
    timestamp: 1700000000,
    metadata: metadata,
  );
}
