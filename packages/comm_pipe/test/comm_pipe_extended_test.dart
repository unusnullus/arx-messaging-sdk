import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

import 'helpers.dart';

void main() {
  group('CommPipe edge cases', () {
    late InMemoryEventStore store;
    late MockOutboundTransport outTransport;
    late MockInboundTransport inTransport;
    late CommPipe pipe;

    setUp(() async {
      store = InMemoryEventStore();
      outTransport = MockOutboundTransport();
      inTransport = MockInboundTransport();

      pipe = CommPipe(
        config: const CommPipeConfig(batchIntervalMs: 50, processInterval: Duration(milliseconds: 50)),
        store: store,
        transports: TransportBundle(inbound: inTransport, outbound: outTransport),
        registry: kTestEventTypeRegistry,
      );
      await pipe.start();
    });

    tearDown(() => pipe.dispose());

    // ── Outbound edge cases ──────────────────────────────────────────

    test('send to empty recipients list creates no store entries', () async {
      final tickets = await pipe.send(type: TestEventTypes.directMessage, payload: {'text': 'nobody'}, recipients: []);

      expect(store.outbound, isEmpty);
      expect(tickets, isEmpty);
    });

    test('send with high priority call event', () async {
      final tickets = await pipe.send(
        type: TestEventTypes.incomingCall,
        payload: {'sdp': 'v=0...'},
        recipients: ['r1'],
        options: const SendOptions(priority: Priority.high),
      );
      final ticket = tickets['r1']!;

      expect(store.outbound.first.priority, Priority.high);
      expect(ticket.currentStatus, EventStatus.queued);
    });

    test('send with low priority typing event', () async {
      await pipe.send(
        type: TestEventTypes.chatTyping,
        payload: {'chatId': 'c1'},
        recipients: ['r1'],
        options: const SendOptions(priority: Priority.low),
      );

      expect(store.outbound.first.priority, Priority.low);
    });

    test('flush after transport failure does not corrupt state', () async {
      outTransport.resultBuilder = (_) => throw Exception('network down');

      await pipe.send(type: TestEventTypes.directMessage, payload: {'text': 'fail'}, recipients: ['r1']);

      try {
        await pipe.flush();
      } catch (_) {}

      await pipe.send(type: TestEventTypes.directMessage, payload: {'text': 'retry'}, recipients: ['r1']);

      outTransport.resultBuilder = null;
      await pipe.flush();

      expect(outTransport.sentBatches, isNotEmpty);
    });

    test('getTicket returns null for unknown ID', () {
      expect(pipe.getTicket('unknown'), isNull);
    });

    // ── Inbound edge cases ───────────────────────────────────────────

    test('inbound event with all event types dispatches to correct channels', () async {
      final msgEvents = <Envelope>[];
      final callEvents = <Envelope>[];
      final presEvents = <Envelope>[];
      final sysEvents = <Envelope>[];

      pipe.on(EventChannel.message).listen(msgEvents.add);
      pipe.on(EventChannel.call).listen(callEvents.add);
      pipe.on(EventChannel.presence).listen(presEvents.add);
      pipe.on(EventChannel.system).listen(sysEvents.add);

      final testEvents = [
        ('direct_message', EventChannel.message),
        ('incoming_call', EventChannel.call),
        ('user_online', EventChannel.presence),
        // message_ack is handled internally (delivery bookkeeping), not dispatched.
        ('user_deleted', EventChannel.system),
      ];

      for (var i = 0; i < testEvents.length; i++) {
        final String wireName = testEvents[i].$1;
        // `direct_message` is encrypted on the wire (Base64WrapperCodec); call
        // signaling events are plaintext after the call-encryption rollback.
        final String data = wireName == 'direct_message' ? b64('{}') : '{}';
        inTransport.emit(RawInboundEvent(id: 'e$i', name: wireName, data: data, senderAddr: 'sender', timestamp: i * 1000));
      }

      await Future<void>.delayed(const Duration(milliseconds: 200));

      expect(msgEvents.length, 1);
      expect(callEvents.length, 1);
      expect(presEvents.length, 1);
      expect(sysEvents.length, 1);
    });

    test('unknown event type is silently dropped', () async {
      final received = <Envelope>[];
      pipe.on(EventChannel.message).listen(received.add);
      pipe.on(EventChannel.other).listen(received.add);
      pipe.on(EventChannel.presence).listen(received.add);
      pipe.on(EventChannel.system).listen(received.add);

      inTransport.emit(const RawInboundEvent(id: 'unknown1', name: 'totally_fake_event', data: '{}', senderAddr: 's1', timestamp: 1000));

      await Future<void>.delayed(const Duration(milliseconds: 200));
      expect(received, isEmpty);
    });

    test('malformed JSON in inbound payload is handled gracefully', () async {
      final received = <Envelope>[];
      pipe.on(EventChannel.message).listen(received.add);

      inTransport.emit(
        RawInboundEvent(id: 'bad1', name: 'direct_message', data: b64('not valid json {{{'), senderAddr: 's1', timestamp: 1000),
      );

      await Future<void>.delayed(const Duration(milliseconds: 200));
      expect(received, isEmpty);
    });

    test('rapid duplicate inbound events are deduplicated', () async {
      final received = <Envelope>[];
      pipe.on(EventChannel.message).listen(received.add);

      for (var i = 0; i < 10; i++) {
        inTransport.emit(
          RawInboundEvent(id: 'same_id', name: 'direct_message', data: b64('{"seq":$i}'), senderAddr: 's1', timestamp: 1000),
        );
        await Future<void>.delayed(const Duration(milliseconds: 5));
      }

      await Future<void>.delayed(const Duration(milliseconds: 100));
      await pipe.processInbound();
      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(received.length, 1);
    });

    // ── Subscribe with type filter ───────────────────────────────────

    test('on() with type filter only delivers matching types', () async {
      final locationOnly = <Envelope>[];
      pipe.on(EventChannel.message, types: {TestEventTypes.locationMessage}).listen(locationOnly.add);

      inTransport.emit(RawInboundEvent(id: 'e1', name: 'direct_message', data: b64('{"text":"skip"}'), senderAddr: 's1', timestamp: 1000));
      inTransport.emit(RawInboundEvent(id: 'e2', name: 'location_message', data: b64('{"lat":48}'), senderAddr: 's1', timestamp: 1001));

      await Future<void>.delayed(const Duration(milliseconds: 200));
      expect(locationOnly.length, 1);
      expect(locationOnly.first.type, TestEventTypes.locationMessage);
    });

    // ── Lifecycle ────────────────────────────────────────────────────

    test('stop prevents further processing', () async {
      pipe.stop();

      inTransport.emit(const RawInboundEvent(id: 'late', name: 'direct_message', data: '{}', senderAddr: 's1', timestamp: 9999));

      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(store.inbound, isEmpty);
    });

    test('processInbound can be called manually', () async {
      pipe.stop();

      store.inbound.add(
        InboundEntry(eventId: 'manual1', eventName: 'direct_message', rawData: b64('{"text":"manual"}'), senderAddr: 's1', timestamp: 1000),
      );

      final received = <Envelope>[];
      pipe.on(EventChannel.message).listen(received.add);

      await pipe.processInbound();
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(received.length, 1);
      expect(received.first.payload['text'], 'manual');
    });

    // ── Batch inbound through pipe ────────────────────────────────

    test('batch inbound frame processes all events through the pipe', () async {
      final received = <Envelope>[];
      pipe.on(EventChannel.message).listen(received.add);
      pipe.on(EventChannel.call).listen(received.add);

      inTransport.emit(RawInboundEvent(id: 'b1', name: 'direct_message', data: b64('{"text":"hi"}'), senderAddr: 's1', timestamp: 1000));
      inTransport.emit(RawInboundEvent(id: 'b2', name: 'direct_message', data: b64('{"text":"there"}'), senderAddr: 's1', timestamp: 1001));
      inTransport.emit(RawInboundEvent(id: 'b3', name: 'incoming_call', data: '{"sdp":"..."}', senderAddr: 's2', timestamp: 1002));

      await Future<void>.delayed(const Duration(milliseconds: 200));

      expect(received.length, 3);
      expect(received.where((e) => e.type == TestEventTypes.directMessage).length, 2);
      expect(received.where((e) => e.type == TestEventTypes.incomingCall).length, 1);
    });

    test('batch inbound deduplicates across events with same id', () async {
      final received = <Envelope>[];
      pipe.on(EventChannel.message).listen(received.add);

      inTransport.emit(RawInboundEvent(id: 'dup1', name: 'direct_message', data: b64('{"v":1}'), senderAddr: 's1', timestamp: 1000));
      await Future<void>.delayed(const Duration(milliseconds: 10));
      inTransport.emit(RawInboundEvent(id: 'dup1', name: 'direct_message', data: b64('{"v":2}'), senderAddr: 's1', timestamp: 1000));

      await Future<void>.delayed(const Duration(milliseconds: 200));
      expect(received.length, 1);
    });

    test('codec registration applies to encode and decode', () async {
      final custom = _CountingCodec();
      pipe.codecs.register(TestEventTypes.directMessage, custom);

      await pipe.send(type: TestEventTypes.directMessage, payload: {'text': 'encoded'}, recipients: ['r1']);

      expect(custom.encodeCount, 1);

      store.inbound.add(
        const InboundEntry(
          eventId: 'dec1',
          eventName: 'direct_message',
          rawData: '{"text":"decode me"}',
          senderAddr: 's1',
          timestamp: 1000,
        ),
      );

      await pipe.processInbound();
      expect(custom.decodeCount, 1);
    });
  });

  group('CommPipeConfig', () {
    test('default values are sensible', () {
      const config = CommPipeConfig();
      expect(config.batchIntervalMs, 500);
      expect(config.batchMaxSize, 100);
      expect(config.defaultCodec, isNull);
      expect(config.retryCooldown, const Duration(seconds: 60));
      expect(config.processInterval, const Duration(seconds: 1));
      expect(config.retryPolicy.maxAttempts, 5);
    });

    test('custom values are preserved', () {
      const config = CommPipeConfig(
        batchIntervalMs: 100,
        batchMaxSize: 50,
        retryCooldown: Duration(seconds: 30),
        processInterval: Duration(milliseconds: 200),
        retryPolicy: RetryPolicy.exponential(maxAttempts: 9),
      );
      expect(config.batchIntervalMs, 100);
      expect(config.batchMaxSize, 50);
      expect(config.retryCooldown.inSeconds, 30);
      expect(config.processInterval.inMilliseconds, 200);
      expect(config.retryPolicy.maxAttempts, 9);
    });
  });

  group('CommPipe RetryPolicy wiring', () {
    test('RetryPolicy.maxAttempts is honoured end-to-end', () async {
      final InMemoryEventStore store = InMemoryEventStore();
      final MockOutboundTransport outTransport = MockOutboundTransport()
        ..resultBuilder = (_) =>
            const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: false, error: 'boom');
      final MockInboundTransport inTransport = MockInboundTransport();

      final CommPipe pipe = CommPipe(
        config: const CommPipeConfig(retryPolicy: RetryPolicy.exponential(maxAttempts: 2)),
        store: store,
        transports: TransportBundle(inbound: inTransport, outbound: outTransport),
        registry: kTestEventTypeRegistry,
      );
      addTearDown(pipe.dispose);

      final Map<String, SendTicket> tickets = await pipe.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'text': 'wiring'},
        recipients: const <String>['r1'],
      );

      await pipe.flush();
      expect(store.outbound, hasLength(1));
      expect(store.outbound.first.sendAttempts, 1);

      await pipe.flush();
      expect(store.outbound, isEmpty, reason: 'maxAttempts=2 budget exhausted after 2 failures');
      expect(tickets['r1']!.currentStatus, EventStatus.failed);
      expect(await store.hasOutboundEvent(tickets['r1']!.eventId), isFalse);
    });
  });

  group('TransportBundle', () {
    test('requires inbound and outbound', () {
      final bundle = TransportBundle(inbound: MockInboundTransport(), outbound: MockOutboundTransport());
      expect(bundle.inbound, isNotNull);
      expect(bundle.outbound, isNotNull);
    });
  });
}

class _CountingCodec implements EventCodec {
  int encodeCount = 0;
  int decodeCount = 0;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async {
    encodeCount++;
    return '{"counted":true}';
  }

  @override
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required EventType type, String? encryptionType}) async {
    decodeCount++;
    return {'counted': true};
  }
}
