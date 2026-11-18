import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

void main() {
  group('Base64WrapperCodec', () {
    const inner = PassthroughCodec();
    const codec = Base64WrapperCodec(inner: inner);

    group('encrypted event type', () {
      const type = TestEventTypes.directMessage; // encrypt: true

      test('encode wraps inner output in base64', () async {
        final result = await codec.encode({'k': 'v'}, recipientId: 'r1', type: type);
        // Inner PassthroughCodec produces JSON; Base64WrapperCodec wraps it.
        final innerResult = await inner.encode({'k': 'v'}, recipientId: 'r1', type: type);
        expect(result, isNot(equals(innerResult)));
      });

      test('encode/decode round-trips correctly', () async {
        final payload = <String, dynamic>{'id': '123', 'value': 42};
        final encoded = await codec.encode(payload, recipientId: 'r1', type: type);
        final decoded = await codec.decode(encoded, senderId: 's1', type: type);
        expect(decoded['id'], '123');
        expect(decoded['value'], 42);
      });
    });

    group('unconditional wrapping (PRD-CP-37)', () {
      // Base64WrapperCodec no longer short-circuits on `encrypt: false`.
      // The DI/factory layer is responsible for only registering this
      // codec for types whose `b64encode` is `true`, so when the codec
      // runs it must always add (and strip) the outer base64 frame.

      test('encode wraps regardless of EventType.encrypt', () async {
        const plaintextType = TestEventTypes.messageDeleted; // encrypt: false
        final payload = <String, dynamic>{'message_id': 'abc'};
        final encoded = await codec.encode(payload, recipientId: 'r1', type: plaintextType);
        final innerEncoded = await inner.encode(payload, recipientId: 'r1', type: plaintextType);
        expect(encoded, isNot(equals(innerEncoded)));
      });

      test('decode rejects non-base64 input even for plaintext types', () async {
        const plaintextType = TestEventTypes.messageDeleted;
        const rawJson = '{"timestamp":1776414697234,"message_id":"7f4d8746-7540-483a-8266-8fcb7415ddab"}';
        await expectLater(() => codec.decode(rawJson, senderId: 's1', type: plaintextType), throwsFormatException);
      });
    });
  });

  group('PassthroughCodec', () {
    const codec = PassthroughCodec();

    test('encode produces valid JSON', () async {
      final result = await codec.encode({'key': 'value'}, recipientId: 'r1', type: TestEventTypes.directMessage);
      expect(result, '{"key":"value"}');
    });

    test('decode reverses encode', () async {
      final original = {
        'num': 42,
        'nested': {'a': true},
      };
      final encoded = await codec.encode(original, recipientId: 'r1', type: TestEventTypes.directMessage);
      final decoded = await codec.decode(encoded, senderId: 's1', type: TestEventTypes.directMessage);
      expect(decoded['num'], 42);
      expect((decoded['nested'] as Map)['a'], true);
    });
  });

  group('CodecRegistry', () {
    test('returns default codec when no override', () {
      final registry = CodecRegistry();
      final codec = registry.resolve(TestEventTypes.directMessage);
      expect(codec, isA<PassthroughCodec>());
    });

    test('returns registered codec for specific type', () {
      final custom = _UpperCaseCodec();
      final registry = CodecRegistry();
      registry.register(TestEventTypes.incomingCall, custom);

      expect(registry.resolve(TestEventTypes.incomingCall), same(custom));
      expect(registry.resolve(TestEventTypes.directMessage), isA<PassthroughCodec>());
    });

    test('per-call override takes precedence', () {
      final custom = _UpperCaseCodec();
      const override = PassthroughCodec();
      final registry = CodecRegistry();
      registry.register(TestEventTypes.incomingCall, custom);

      expect(registry.resolve(TestEventTypes.incomingCall, override: override), same(override));
    });

    test('registerAll applies to multiple types', () {
      final custom = _UpperCaseCodec();
      final registry = CodecRegistry();
      registry.registerAll([TestEventTypes.incomingCall, TestEventTypes.acceptedCall], custom);

      expect(registry.resolve(TestEventTypes.incomingCall), same(custom));
      expect(registry.resolve(TestEventTypes.acceptedCall), same(custom));
    });
  });
}

class _UpperCaseCodec implements EventCodec {
  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async =>
      payload.toString().toUpperCase();

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => {'raw': encodedPayload};
}
