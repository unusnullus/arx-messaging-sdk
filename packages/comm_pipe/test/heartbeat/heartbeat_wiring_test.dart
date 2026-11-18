import 'dart:convert';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:get_it/get_it.dart';
import 'package:test/test.dart';

import '../fixtures/test_event_types.dart';
import '../helpers.dart';

void main() {
  group('Heartbeat wiring (PRD-CP-43)', () {
    // ── H-o — registry force-include ─────────────────────────────────

    test('H-o: EventTypeRegistry force-includes commPipeHeartbeat even when absent', () {
      final EventTypeRegistry registry = EventTypeRegistry(const <EventType>[]);
      expect(registry.fromWireValue('heartbeat'), EventType.commPipeHeartbeat);
    });

    test('H-o: heartbeat type carries the pinned wire contract', () {
      const EventType hb = EventType.commPipeHeartbeat;
      expect(hb.wireValue, 'heartbeat');
      expect(hb.batchNode, 'messages.heartbeat');
      expect(hb.encrypt, isFalse);
      expect(hb.b64encode, isFalse);
      expect(hb.ack, EventAck.noAck);
      expect(hb.source, EventSource.sender);
    });

    // ── H-p — codec registration (DI + factory) ──────────────────────

    test('H-p: CommPipeDI registers PassthroughCodec for heartbeat regardless of default codec', () async {
      final GetIt locator = GetIt.asNewInstance();
      addTearDown(() async {
        if (locator.isRegistered<CommPipe>()) locator<CommPipe>().dispose();
        await locator.reset();
      });

      CommPipeDI.register(
        locator,
        store: InMemoryEventStore(),
        inboundTransport: MockInboundTransport(),
        outboundTransport: MockOutboundTransport(),
        clock: SystemClock(),
        registry: kTestEventTypeRegistry,
        config: CommPipeConfig(defaultCodec: _UpperCaseCodec()),
      );

      final EventCodec resolved = locator<CodecRegistry>().resolve(EventType.commPipeHeartbeat);
      expect(resolved, isA<PassthroughCodec>());
    });

    test('H-p: CommPipe factory routes heartbeat through PassthroughCodec', () {
      final CommPipe pipe = CommPipe(
        config: CommPipeConfig(defaultCodec: _UpperCaseCodec()),
        store: InMemoryEventStore(),
        transports: TransportBundle(inbound: MockInboundTransport(), outbound: MockOutboundTransport()),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(pipe.dispose);

      expect(pipe.codecs.resolve(EventType.commPipeHeartbeat), isA<PassthroughCodec>());
    });

    // ── H-q — default-off ─────────────────────────────────────────────

    test('H-q: heartbeat is off by default in CommPipeConfig', () {
      const CommPipeConfig config = CommPipeConfig();
      expect(config.heartbeatEnabled, isFalse);
      expect(config.heartbeatConfig.enabled, isFalse);
      expect(config.heartbeatInterval, const Duration(seconds: 10));
      expect(config.heartbeatReconnectMultiplier, 1.5);
    });

    test('H-q: default CommPipe emits no heartbeat even when the socket is idle', () async {
      final MockOutboundTransport out = MockOutboundTransport();
      final CommPipe pipe = CommPipe(
        config: const CommPipeConfig(),
        store: InMemoryEventStore(),
        transports: TransportBundle(inbound: MockInboundTransport(), outbound: out),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(pipe.dispose);

      await pipe.start();
      await Future<void>.delayed(const Duration(milliseconds: 80));
      pipe.stop();

      final Iterable<OutboundEnvelope> hb = out.sentBatches
          .expand((List<OutboundEnvelope> b) => b)
          .where((OutboundEnvelope e) => e.type == EventType.commPipeHeartbeat.wireValue);
      expect(hb, isEmpty);
    });

    // ── Outbound batch skeleton node ─────────────────────────────────

    test('HttpBatchOutboundTransport routes heartbeat into messages.heartbeat', () async {
      late Map<String, dynamic> sentBody;
      final HttpBatchOutboundTransport transport = HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: Uri.parse('https://example.test/v3/batch'),
          registry: kTestEventTypeRegistry,
          post: ({required Uri uri, required Map<String, String> headers, required String body, required Duration timeout}) async {
            sentBody = jsonDecode(body) as Map<String, dynamic>;
            return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1234}');
          },
        ),
      );

      await transport.sendBatch(<OutboundEnvelope>[
        const OutboundEnvelope(
          eventId: 'hb-1',
          type: 'heartbeat',
          recipientAddr: 'self-addr',
          encodedPayload: '{"t":123,"s":1}',
          timestamp: 1700000000,
        ),
      ]);

      final Map<String, dynamic> messages = sentBody['messages'] as Map<String, dynamic>;
      expect(messages.containsKey('heartbeat'), isTrue, reason: 'skeleton must expose the heartbeat node');
      expect((messages['heartbeat'] as List<dynamic>).length, 1);
    });
  });
}

class _UpperCaseCodec implements EventCodec {
  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async =>
      payload.toString().toUpperCase();

  @override
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required EventType type, String? encryptionType}) async =>
      <String, dynamic>{'raw': encodedPayload};
}
