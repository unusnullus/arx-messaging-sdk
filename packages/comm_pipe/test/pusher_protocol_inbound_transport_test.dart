import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';

void main() {
  group('PusherProtocolInboundTransport', () {
    late _FakeRuntime runtime;
    late PusherProtocolInboundTransport transport;

    setUp(() {
      runtime = _FakeRuntime();
      transport = PusherProtocolInboundTransport(
        runtime: runtime.runtime,
        config: PusherInboundTransportConfig(registry: kTestEventTypeRegistry, idGenerator: () => 'generated-id', nowMs: () => 7777),
      );
    });

    tearDown(() async {
      await transport.dispose();
      await runtime.dispose();
    });

    test('mixed batches keep E2E receipts while ephemeral and client content bypass ingest', () async {
      await transport.dispose();
      const PusherFramePolicy policy = PusherFramePolicy(
        memoryOnlyEventPrefixes: <String>{'nexo_'},
        discardedEventPrefixes: <String>{'client-'},
      );
      transport = PusherProtocolInboundTransport(
        runtime: runtime.runtime,
        config: PusherInboundTransportConfig(
          registry: kTestEventTypeRegistry,
          framePolicy: policy,
          idGenerator: () => 'generated-id',
          nowMs: () => 0,
        ),
      );
      final List<RawInboundEvent> events = <RawInboundEvent>[];
      final StreamSubscription<RawInboundEvent> subscription = transport.events.listen(events.add);
      addTearDown(subscription.cancel);
      await transport.connect();
      final Future<RawInboundEvent> accepted = transport.events.first;
      runtime.emit(
        InboundFrame(
          name: 'batch',
          channelName: 'private-test',
          transportReceiptId: 'mixed',
          data: jsonEncode(<dynamic>[
            <String, dynamic>{'name': 'nexo_chat_draft', 'uuid': 'draft', 'text': 'ephemeral'},
            <String, dynamic>{'name': 'client-forged', 'uuid': 'forged'},
            <String, dynamic>{'name': 'direct_message', 'uuid': 'e2e', 'payload': 'ciphertext'},
          ]),
        ),
      );
      await accepted;
      expect(events, hasLength(1));
      expect(events.single.id, 'e2e');
      expect(runtime.memoryFrames.single.name, 'nexo_chat_draft');
      expect(runtime.memoryFrames.single.channelName, 'private-test');
      expect(runtime.acceptedReceipts, isEmpty);
      expect(policy.mayLogBody('batch'), isFalse);
      await transport.confirmAccepted(events.single);
      expect(runtime.acceptedReceipts, <String>['mixed']);
    });

    test('maps known wire name and extracts metadata', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);

      await transport.connect();

      runtime.emit(const InboundFrame(name: 'direct_message', data: '{"uuid":"u1","registration_id":"s1","timestamp":123,"is_busy":true}'));

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, hasLength(1));
      expect(events.single.id, 'u1');
      expect(events.single.name, 'direct_message');
      expect(events.single.senderAddr, 's1');
      expect(events.single.timestamp, 123);
      expect(events.single.isBusy, isTrue);
    });

    test('applies senderAddrResolver to derive a device-scoped senderAddr from a sibling field', () async {
      final _FakeRuntime localRuntime = _FakeRuntime();
      final PusherProtocolInboundTransport localTransport = PusherProtocolInboundTransport(
        runtime: localRuntime.runtime,
        config: PusherInboundTransportConfig(
          registry: kTestEventTypeRegistry,
          idGenerator: () => 'generated-id',
          nowMs: () => 7777,
          senderAddrResolver: (String base, Map<String, dynamic> frame) {
            final Object? token = frame['installation_token'];
            return (token is String && token.isNotEmpty && base.isNotEmpty) ? '$base::$token' : base;
          },
        ),
      );
      final events = <RawInboundEvent>[];
      localTransport.events.listen(events.add);
      await localTransport.connect();

      localRuntime.emit(
        const InboundFrame(name: 'direct_message', data: '{"uuid":"u1","registration_id":"s1","installation_token":"tok1"}'),
      );
      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events.single.senderAddr, 's1::tok1');

      // No token in the frame → base sender used verbatim.
      localRuntime.emit(const InboundFrame(name: 'direct_message', data: '{"uuid":"u2","registration_id":"s2"}'));
      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events.last.senderAddr, 's2');

      await localTransport.dispose();
      await localRuntime.dispose();
    });

    test('uses fallbacks when metadata keys are missing', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);

      await transport.connect();
      runtime.emit(const InboundFrame(name: 'message_ack', data: '{}'));

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, hasLength(1));
      expect(events.single.id, 'generated-id');
      expect(events.single.senderAddr, '0');
      expect(events.single.timestamp, 7777);
      expect(events.single.isBusy, isFalse);
    });

    test('sender-origin empty string payload does not become json-encoded quotes', () async {
      final List<RawInboundEvent> events = <RawInboundEvent>[];
      transport.events.listen(events.add);

      await transport.connect();
      runtime.emit(
        InboundFrame(
          name: 'accepted_call',
          data: jsonEncode(<String, dynamic>{'uuid': 'u-empty-payload', 'registration_id': '0xabc', 'timestamp': 999, 'payload': ''}),
        ),
      );

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, hasLength(1));
      expect(events.single.name, 'accepted_call');
      expect(events.single.data, '{}');
      expect(events.single.id, 'u-empty-payload');
      expect(events.single.senderAddr, '0xabc');
      expect(events.single.timestamp, 999);
    });

    test('filters configured special events and triggers callback', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);

      await transport.connect();
      runtime.emit(const InboundFrame(name: 'update_status', data: '{"status":"ok"}'));

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, isEmpty);
      expect(runtime.filteredEventNames, ['update_status']);
    });

    test('releases a journal receipt only after the raw event is accepted', () async {
      final List<RawInboundEvent> events = <RawInboundEvent>[];
      transport.events.listen(events.add);
      await transport.connect();

      runtime.emit(
        const InboundFrame(
          name: 'direct_message',
          data: '{"uuid":"journal-1","registration_id":"sender"}',
          transportReceiptId: 'receipt-1',
        ),
      );
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(events.single.transportReceiptId, 'receipt-1');
      expect(runtime.acceptedReceipts, isEmpty);

      await transport.confirmAccepted(events.single);
      expect(runtime.acceptedReceipts, <String>['receipt-1']);
    });

    test('releases a batched journal receipt after every emitted part is accepted', () async {
      final List<RawInboundEvent> events = <RawInboundEvent>[];
      transport.events.listen(events.add);
      await transport.connect();

      runtime.emit(
        InboundFrame(
          name: 'batch',
          data: jsonEncode(<Map<String, dynamic>>[
            <String, dynamic>{'uuid': 'journal-a', 'name': 'direct_message'},
            <String, dynamic>{'uuid': 'journal-b', 'name': 'direct_message'},
          ]),
          transportReceiptId: 'receipt-batch',
        ),
      );
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(events, hasLength(2));
      expect(events.map((RawInboundEvent event) => event.transportReceiptParts), everyElement(2));

      await transport.confirmAccepted(events.last);
      await transport.confirmAccepted(events.last);
      expect(runtime.acceptedReceipts, isEmpty, reason: 'the same batch part cannot release the journal frame twice');

      await transport.confirmAccepted(events.first);
      expect(runtime.acceptedReceipts, <String>['receipt-batch']);
    });

    test('passes through unknown event names', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);

      await transport.connect();
      runtime.emit(const InboundFrame(name: 'not_a_known_event', data: '{}'));

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, hasLength(1));
      expect(events.single.name, 'not_a_known_event');
    });

    test('gracefully skips malformed json payload', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);

      await transport.connect();
      runtime.emit(const InboundFrame(name: 'direct_message', data: '{"broken_json"', transportReceiptId: 'malformed-receipt'));

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, isEmpty);
      expect(runtime.acceptedReceipts, <String>[
        'malformed-receipt',
      ], reason: 'an irrecoverably malformed frame must not poison the native journal');
    });

    test('releases a filtered-event receipt after the host callback completes', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);

      await transport.connect();
      runtime.emit(const InboundFrame(name: 'update_status', data: '{"status":"ok"}', transportReceiptId: 'filtered-receipt'));

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, isEmpty);
      expect(runtime.filteredEventNames, contains('update_status'));
      expect(runtime.acceptedReceipts, <String>['filtered-receipt']);
    });

    test('waitForConnection delegates with timeout and starts listening', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);

      await transport.waitForConnection(timeout: const Duration(seconds: 3));
      expect(runtime.waitTimeouts, [const Duration(seconds: 3)]);

      runtime.emit(const InboundFrame(name: 'message_seen', data: '{"uuid":"u2","registration_id":"s2","timestamp":222}'));
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(events, hasLength(1));
      expect(events.single.id, 'u2');
      expect(runtime.onConnectedCalls, 1);
    });

    test('listens before runtime connect can drain a persisted frame', () async {
      final List<RawInboundEvent> events = <RawInboundEvent>[];
      transport.events.listen(events.add);
      runtime.frameOnConnect = const InboundFrame(
        name: 'direct_message',
        data: '{"uuid":"restored-before-connect","registration_id":"sender"}',
      );

      await transport.connect();
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(events.single.id, 'restored-before-connect');
    });

    test('connect/disconnect delegates and isConnected mirrors runtime', () async {
      expect(transport.isConnected, isFalse);

      await transport.connect();
      expect(runtime.connectCalls, 1);
      expect(transport.isConnected, isTrue);

      await transport.disconnect();
      expect(runtime.disconnectCalls, 1);
      expect(transport.isConnected, isFalse);
    });

    test('events stream is broadcast to multiple listeners', () async {
      final listenerA = <RawInboundEvent>[];
      final listenerB = <RawInboundEvent>[];

      transport.events.listen(listenerA.add);
      transport.events.listen(listenerB.add);

      await transport.connect();
      runtime.emit(const InboundFrame(name: 'chat_deleted', data: '{"uuid":"u3","registration_id":"s3","timestamp":333}'));
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(listenerA, hasLength(1));
      expect(listenerB, hasLength(1));
      expect(listenerA.single.id, 'u3');
      expect(listenerB.single.id, 'u3');
    });
    // ── Batch inbound frames ───────────────────────────────────────

    group('batch inbound frames', () {
      test('array payload emits one RawInboundEvent per element', () async {
        final events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        final batch = [
          {'uuid': 'b1', 'registration_id': 's1', 'timestamp': 100, 'name': 'direct_message'},
          {'uuid': 'b2', 'registration_id': 's2', 'timestamp': 200, 'name': 'direct_message'},
          {'uuid': 'b3', 'registration_id': 's3', 'timestamp': 300, 'name': 'direct_message'},
        ];
        runtime.emit(InboundFrame(name: 'batch', data: jsonEncode(batch)));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(3));
        expect(events[0].id, 'b1');
        expect(events[1].id, 'b2');
        expect(events[2].id, 'b3');
      });

      test('array element uses its own name field', () async {
        final events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        final batch = [
          {'uuid': 'n1', 'registration_id': 's1', 'timestamp': 100, 'name': 'text_message'},
          {'uuid': 'n2', 'registration_id': 's1', 'timestamp': 200, 'name': 'call_offer'},
        ];
        runtime.emit(InboundFrame(name: 'batch', data: jsonEncode(batch)));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(2));
        expect(events[0].name, 'text_message');
        expect(events[1].name, 'call_offer');
      });

      test('array element without name falls back to frame name', () async {
        final events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        final batch = [
          {'uuid': 'f1', 'registration_id': 's1', 'timestamp': 100},
          {'uuid': 'f2', 'registration_id': 's1', 'timestamp': 200},
        ];
        runtime.emit(InboundFrame(name: 'text_message', data: jsonEncode(batch)));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(2));
        expect(events[0].name, 'text_message');
        expect(events[1].name, 'text_message');
      });

      test('mixed array with filtered events skips filtered elements', () async {
        final events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        final batch = [
          {'uuid': 'm1', 'registration_id': 's1', 'timestamp': 100, 'name': 'direct_message'},
          {'uuid': 'm2', 'registration_id': 's1', 'timestamp': 200, 'name': 'update_status'},
          {'uuid': 'm3', 'registration_id': 's1', 'timestamp': 300, 'name': 'direct_message'},
        ];
        runtime.emit(InboundFrame(name: 'batch', data: jsonEncode(batch)));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(2));
        expect(events[0].id, 'm1');
        expect(events[1].id, 'm3');
        expect(runtime.filteredEventNames, contains('update_status'));
      });

      test('array with non-Map elements ignores them gracefully', () async {
        final events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        final batchJson = jsonEncode([
          {'uuid': 'g1', 'registration_id': 's1', 'timestamp': 100, 'name': 'direct_message'},
          'garbage',
          42,
          {'uuid': 'g2', 'registration_id': 's1', 'timestamp': 200, 'name': 'direct_message'},
        ]);
        runtime.emit(InboundFrame(name: 'batch', data: batchJson));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(2));
        expect(events[0].id, 'g1');
        expect(events[1].id, 'g2');
      });

      test('empty array emits nothing', () async {
        final events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        runtime.emit(const InboundFrame(name: 'batch', data: '[]'));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, isEmpty);
      });

      test('each array element gets its own re-encoded rawData', () async {
        final events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        final batch = [
          {'uuid': 'r1', 'registration_id': 's1', 'timestamp': 100, 'name': 'msg', 'payload': 'aaa'},
          {'uuid': 'r2', 'registration_id': 's1', 'timestamp': 200, 'name': 'msg', 'payload': 'bbb'},
        ];
        runtime.emit(InboundFrame(name: 'batch', data: jsonEncode(batch)));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(2));

        final decoded0 = jsonDecode(events[0].data) as Map<String, dynamic>;
        final decoded1 = jsonDecode(events[1].data) as Map<String, dynamic>;
        expect(decoded0['payload'], 'aaa');
        expect(decoded0['uuid'], 'r1');
        expect(decoded1['payload'], 'bbb');
        expect(decoded1['uuid'], 'r2');
      });

      test('single object payload still works (regression)', () async {
        final events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        runtime.emit(const InboundFrame(name: 'direct_message', data: '{"uuid":"s1","registration_id":"sender","timestamp":999}'));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(1));
        expect(events.single.id, 's1');
        expect(events.single.name, 'direct_message');
      });
    });

    // ── seqno extraction ──────────────────────────────────────────────

    test('extracts seqno from wire payload', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);
      await transport.connect();

      runtime.emit(
        InboundFrame(
          name: 'direct_message',
          data: jsonEncode({'uuid': 'sq1', 'registration_id': 'sender1', 'timestamp': 5000, 'seqno': 42, 'payload': '{}'}),
        ),
      );

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, hasLength(1));
      expect(events.single.seqno, 42);
    });

    test('seqno is null when absent from payload', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);
      await transport.connect();

      runtime.emit(
        InboundFrame(
          name: 'direct_message',
          data: jsonEncode({'uuid': 'sq2', 'registration_id': 'sender1', 'timestamp': 5001, 'payload': '{}'}),
        ),
      );

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, hasLength(1));
      expect(events.single.seqno, isNull);
    });

    test('extracts seqno from string value', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);
      await transport.connect();

      runtime.emit(
        InboundFrame(
          name: 'direct_message',
          data: jsonEncode({'uuid': 'sq3', 'registration_id': 'sender1', 'timestamp': 5002, 'seqno': '7', 'payload': '{}'}),
        ),
      );

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, hasLength(1));
      expect(events.single.seqno, 7);
    });

    test('extracts seqno from batch frame items', () async {
      final events = <RawInboundEvent>[];
      transport.events.listen(events.add);
      await transport.connect();

      runtime.emit(
        InboundFrame(
          name: 'batch',
          data: jsonEncode([
            {'uuid': 'b1', 'event': 'direct_message', 'registration_id': 'sender1', 'timestamp': 6000, 'seqno': 10, 'payload': '{}'},
            {'uuid': 'b2', 'event': 'direct_message', 'registration_id': 'sender1', 'timestamp': 6001, 'payload': '{}'},
          ]),
        ),
      );

      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events, hasLength(2));
      expect(events[0].seqno, 10);
      expect(events[1].seqno, isNull);
    });

    // ── PRD-CP-41 §A11 — _extractPayloadData branches ────────────────

    group('PRD-CP-41 A11: _extractPayloadData', () {
      test('server-origin event re-encodes the whole frame as data', () async {
        // `user_online` is a server-origin event. The transport must
        // pass the full frame JSON (not unwrap a nested `payload`)
        // because the body is the frame itself.
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        final Map<String, dynamic> frame = <String, dynamic>{
          'uuid': 'on-1',
          'registration_id': 'srv',
          'timestamp': 100,
          'wallet': '0xabc',
          'is_online': true,
        };
        runtime.emit(InboundFrame(name: 'user_online', data: jsonEncode(frame)));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(1));
        // data is the JSON-encoded full frame, not a nested payload.
        final Map<String, dynamic> decoded = jsonDecode(events.single.data) as Map<String, dynamic>;
        expect(decoded['wallet'], '0xabc');
        expect(decoded['is_online'], isTrue);
      });

      test('unknown wire value falls through to the server-origin path', () async {
        // An unknown wire value (registry-miss) must NOT crash the
        // transport — it falls back to re-encoding the whole frame so
        // upstream consumers can still inspect it.
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        final Map<String, dynamic> frame = <String, dynamic>{
          'uuid': 'unk-1',
          'registration_id': 's1',
          'timestamp': 200,
          'arbitrary_field': 'present',
        };
        runtime.emit(InboundFrame(name: 'never_registered_event', data: jsonEncode(frame)));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(1));
        final Map<String, dynamic> decoded = jsonDecode(events.single.data) as Map<String, dynamic>;
        expect(decoded['arbitrary_field'], 'present');
      });

      test('sender-origin event with non-string nested payload is jsonEncode-d', () async {
        // The hot path is `payload: <ciphertext-string>`, but the
        // contract defensively handles `payload: <Map>` by re-encoding
        // it. This guards against e.g. server-side JSON unwrapping
        // that hands us the inner object directly.
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        runtime.emit(
          InboundFrame(
            name: 'direct_message',
            data: jsonEncode(<String, dynamic>{
              'uuid': 'mp1',
              'registration_id': 's1',
              'timestamp': 300,
              'payload': <String, dynamic>{'nested': 'value'},
            }),
          ),
        );

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(1));
        final Map<String, dynamic> decoded = jsonDecode(events.single.data) as Map<String, dynamic>;
        expect(decoded['nested'], 'value');
      });

      test('sender-origin event with null payload falls back to fallbackRawData', () async {
        // When `payload` is null AND not a string, the transport
        // emits the original frame text untouched (fallbackRawData).
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        const String rawFrame = '{"uuid":"np1","registration_id":"s1","timestamp":400,"payload":null}';
        runtime.emit(const InboundFrame(name: 'direct_message', data: rawFrame));

        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events, hasLength(1));
        expect(events.single.data, rawFrame);
      });
    });

    // ── PRD-CP-41 §B1 — _extractTimestamp coercions ──────────────────

    group('PRD-CP-41 B1: _extractTimestamp coercions', () {
      test('accepts num (double) and rounds to int', () async {
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        runtime.emit(
          InboundFrame(
            name: 'direct_message',
            data: jsonEncode(<String, dynamic>{'uuid': 't1', 'registration_id': 's1', 'timestamp': 5.6, 'payload': '{}'}),
          ),
        );
        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events.single.timestamp, 6);
      });

      test('accepts numeric string and parses to int', () async {
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        runtime.emit(
          InboundFrame(
            name: 'direct_message',
            data: jsonEncode(<String, dynamic>{'uuid': 't2', 'registration_id': 's1', 'timestamp': '42', 'payload': '{}'}),
          ),
        );
        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events.single.timestamp, 42);
      });

      test('falls back to nowMs() on unparseable string', () async {
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        runtime.emit(
          InboundFrame(
            name: 'direct_message',
            data: jsonEncode(<String, dynamic>{'uuid': 't3', 'registration_id': 's1', 'timestamp': 'not-a-number', 'payload': '{}'}),
          ),
        );
        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events.single.timestamp, 7777, reason: 'nowMs() seam from setUp');
      });
    });

    // ── PRD-CP-41 §B2 — _extractIsBusy coercions ─────────────────────

    group('PRD-CP-41 B2: _extractIsBusy coercions', () {
      test('accepts numeric 1 as true', () async {
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        runtime.emit(
          InboundFrame(
            name: 'direct_message',
            data: jsonEncode(<String, dynamic>{'uuid': 'b1', 'registration_id': 's1', 'timestamp': 1, 'is_busy': 1, 'payload': '{}'}),
          ),
        );
        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events.single.isBusy, isTrue);
      });

      test('accepts numeric 0 as false', () async {
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        runtime.emit(
          InboundFrame(
            name: 'direct_message',
            data: jsonEncode(<String, dynamic>{'uuid': 'b2', 'registration_id': 's1', 'timestamp': 1, 'is_busy': 0, 'payload': '{}'}),
          ),
        );
        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events.single.isBusy, isFalse);
      });

      test('accepts string "true" case-insensitively', () async {
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        runtime.emit(
          InboundFrame(
            name: 'direct_message',
            data: jsonEncode(<String, dynamic>{'uuid': 'b3', 'registration_id': 's1', 'timestamp': 1, 'is_busy': 'TrUe', 'payload': '{}'}),
          ),
        );
        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events.single.isBusy, isTrue);
      });

      test('any non-true string is false', () async {
        final List<RawInboundEvent> events = <RawInboundEvent>[];
        transport.events.listen(events.add);
        await transport.connect();

        runtime.emit(
          InboundFrame(
            name: 'direct_message',
            data: jsonEncode(<String, dynamic>{'uuid': 'b4', 'registration_id': 's1', 'timestamp': 1, 'is_busy': 'maybe', 'payload': '{}'}),
          ),
        );
        await Future<void>.delayed(const Duration(milliseconds: 10));
        expect(events.single.isBusy, isFalse);
      });
    });

    // ── PRD-CP-41 §B3 — _extractId non-string fallback ───────────────

    test('PRD-CP-41 B3: _extractId converts numeric uuid via .toString() instead of generator', () async {
      // When uuid arrives as a number (server-side stringification
      // bug, etc.), we must NOT call the configured generator — that
      // would mint a fresh id and break dedup. .toString() preserves
      // identity.
      final List<RawInboundEvent> events = <RawInboundEvent>[];
      transport.events.listen(events.add);
      await transport.connect();

      runtime.emit(
        InboundFrame(
          name: 'direct_message',
          data: jsonEncode(<String, dynamic>{'uuid': 12345, 'registration_id': 's1', 'timestamp': 1, 'payload': '{}'}),
        ),
      );
      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(events.single.id, '12345');
      expect(events.single.id, isNot('generated-id'));
    });
  });

  // ── PRD-125 §8.1 — formatInboundConnectionError diagnostic baseline ─

  group('PRD-125 §5 formatInboundConnectionError', () {
    test('T1-a: includes runtimeType for an injected SocketException', () {
      final String log = formatInboundConnectionError(
        error: const SocketException('Bad file descriptor'),
        lastLifecycle: 'establishedConnection',
        errorsSinceStartup: 1,
      );
      expect(log, contains('runtimeType=SocketException'));
      expect(log, isNot(contains('Bad file descriptor')));
    });

    test('T1-b: includes osErrorCode for SocketException(osError: OSError(errorCode: 9))', () {
      // EBADF — the actual production case from 2026-05-13.
      final String log = formatInboundConnectionError(
        error: const SocketException('Bad file descriptor', osError: OSError('Bad file descriptor', 9)),
        lastLifecycle: 'establishedConnection',
        errorsSinceStartup: 3,
      );
      expect(log, contains('osErrorCode=9'));
      expect(log, isNot(contains('Bad file descriptor')));
    });

    test('T1-c: includes lastLifecycle name when supplied', () {
      final String log = formatInboundConnectionError(
        error: const SocketException('any'),
        lastLifecycle: 'establishedConnection',
        errorsSinceStartup: 1,
      );
      expect(log, contains('lastLifecycle=establishedConnection'));
    });

    test('T1-c bis: lastLifecycle defaults to "none" when no lifecycle has been observed yet', () {
      final String log = formatInboundConnectionError(error: const SocketException('any'), lastLifecycle: null, errorsSinceStartup: 1);
      expect(log, contains('lastLifecycle=none'));
    });

    test('T1-d: includes errorsSinceStartup counter (monotonically increases per call site)', () {
      final String first = formatInboundConnectionError(
        error: const SocketException('a'),
        lastLifecycle: 'establishedConnection',
        errorsSinceStartup: 1,
      );
      final String fifth = formatInboundConnectionError(
        error: const SocketException('a'),
        lastLifecycle: 'establishedConnection',
        errorsSinceStartup: 5,
      );
      expect(first, contains('errorsSinceStartup=1'));
      expect(fifth, contains('errorsSinceStartup=5'));
    });

    test('handles non-SocketException errors without osError lookup throwing', () {
      // Asserts the dynamic `osError` access does not crash for an
      // error type that does not have such a property.
      final String log = formatInboundConnectionError(
        error: const FormatException('private-error'),
        lastLifecycle: 'connecting',
        errorsSinceStartup: 1,
      );
      expect(log, contains('runtimeType=FormatException'));
      expect(log, isNot(contains('private-error')));
      expect(log, isNot(contains('osErrorCode')));
    });

    test('handles null error gracefully', () {
      final String log = formatInboundConnectionError(error: null, lastLifecycle: null, errorsSinceStartup: 0);
      expect(log, contains('connection error: null'));
      expect(log, contains('runtimeType=null'));
    });
  });

  // ── PRD-125 §8.4 — cross-phase integration on the runtime façade ────

  group('PRD-125 §8.4 cross-phase integration', () {
    test('T4-a: connectionEvents stream propagates through PusherInboundRuntime', () async {
      // Build a runtime that exposes a controllable connection-events
      // stream. Asserts the wiring is end-to-end: events emitted on
      // the runtime show up on PusherProtocolInboundTransport.
      final StreamController<InboundTransportConnectionState> events = StreamController<InboundTransportConnectionState>.broadcast();
      addTearDown(events.close);

      final _FakeRuntime fakeRuntime = _FakeRuntime();
      addTearDown(fakeRuntime.dispose);
      final PusherInboundRuntime runtime = PusherInboundRuntime(
        frames: fakeRuntime.runtime.frames,
        connect: fakeRuntime.runtime.connect,
        disconnect: fakeRuntime.runtime.disconnect,
        waitForConnection: fakeRuntime.runtime.waitForConnection,
        isConnected: fakeRuntime.runtime.isConnected,
        connectionEvents: events.stream,
      );
      final PusherProtocolInboundTransport t = PusherProtocolInboundTransport(
        runtime: runtime,
        config: PusherInboundTransportConfig(registry: kTestEventTypeRegistry, idGenerator: () => 'g', nowMs: () => 0),
      );
      addTearDown(t.dispose);

      final List<InboundTransportConnectionState> received = <InboundTransportConnectionState>[];
      t.connectionEvents.listen(received.add);

      events.add(InboundTransportConnectionState.connecting);
      events.add(InboundTransportConnectionState.connected);
      events.add(InboundTransportConnectionState.disconnected);
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(received, <InboundTransportConnectionState>[
        InboundTransportConnectionState.connecting,
        InboundTransportConnectionState.connected,
        InboundTransportConnectionState.disconnected,
      ]);
    });

    test('T4-b: PusherInboundRuntime default connectionEvents is an empty stream', () async {
      final _FakeRuntime fakeRuntime = _FakeRuntime();
      addTearDown(fakeRuntime.dispose);
      // Default — no connectionEvents arg supplied.
      final PusherInboundRuntime runtime = PusherInboundRuntime(
        frames: fakeRuntime.runtime.frames,
        connect: fakeRuntime.runtime.connect,
        disconnect: fakeRuntime.runtime.disconnect,
        waitForConnection: fakeRuntime.runtime.waitForConnection,
        isConnected: fakeRuntime.runtime.isConnected,
      );
      final PusherProtocolInboundTransport t = PusherProtocolInboundTransport(
        runtime: runtime,
        config: PusherInboundTransportConfig(registry: kTestEventTypeRegistry, idGenerator: () => 'g', nowMs: () => 0),
      );
      addTearDown(t.dispose);

      final List<InboundTransportConnectionState> received = <InboundTransportConnectionState>[];
      final StreamSubscription<InboundTransportConnectionState> sub = t.connectionEvents.listen(received.add, onDone: () {});
      addTearDown(sub.cancel);
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(received, isEmpty);
    });

    test('T4-c: PusherChannelsRuntimeConfig.reconnectPolicy default is the conservative production policy', () {
      final PusherChannelsRuntimeConfig cfg = PusherChannelsRuntimeConfig(
        host: 'example.com',
        key: 'k',
        channelName: 'c',
        authEndpoint: Uri.parse('https://example.com/auth'),
      );
      // Spot-check the default values match the PRD's documented
      // production policy (500 ms initial → 15 s cap, 0.2 jitter, hard
      // reset after 3 same-type errors).
      const PusherInboundReconnectPolicy expected = PusherInboundReconnectPolicy();
      expect(cfg.reconnectPolicy.initialDelay, expected.initialDelay);
      expect(cfg.reconnectPolicy.maxDelay, expected.maxDelay);
      expect(cfg.reconnectPolicy.jitterFraction, expected.jitterFraction);
      expect(cfg.reconnectPolicy.hardResetAfterRepeatedErrors, expected.hardResetAfterRepeatedErrors);
    });
  });
}

class _FakeRuntime {
  final StreamController<InboundFrame> _controller = StreamController<InboundFrame>.broadcast();
  final List<String> filteredEventNames = <String>[];
  final List<InboundFrame> memoryFrames = <InboundFrame>[];
  final List<Duration> waitTimeouts = <Duration>[];
  final List<String> acceptedReceipts = <String>[];

  bool connected = false;
  int connectCalls = 0;
  int disconnectCalls = 0;
  int onConnectedCalls = 0;
  InboundFrame? frameOnConnect;

  late final PusherInboundRuntime runtime = PusherInboundRuntime(
    frames: _controller.stream,
    connect: () async {
      connectCalls++;
      connected = true;
      final InboundFrame? frame = frameOnConnect;
      if (frame != null) _controller.add(frame);
    },
    disconnect: () async {
      disconnectCalls++;
      connected = false;
    },
    waitForConnection: (timeout) async {
      waitTimeouts.add(timeout);
      connected = true;
    },
    isConnected: () => connected,
    onFilteredEvent: (name, payload) {
      filteredEventNames.add(name);
    },
    onMemoryOnlyFrame: memoryFrames.add,
    onConnected: () {
      onConnectedCalls++;
    },
    onAccepted: (String receiptId) async {
      acceptedReceipts.add(receiptId);
    },
  );

  void emit(InboundFrame frame) => _controller.add(frame);

  Future<void> dispose() => _controller.close();
}
