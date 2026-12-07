import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;

/// Wire values that must reject JSON-shaped payloads (policy requires encryption).
const List<String> kEncryptedWireValuesUnderTestPolicy = <String>[
  kEncryptedWireValue,
  'user_message',
  'location_message',
  'message_reaction',
  'file_metadata',
  'chat_settings',
  'chat_event',
  'message_consumed',
  'incoming_call',
  'accepted_call',
  'reject_call',
  'end_call',
  'call_candidate_add',
  'renegotiate_call',
  'user_online',
  'user_offline',
  'chat_typing',
  'seen_message',
  'low_prekeys_count',
];

void main() {
  setUpAll(ensureSignalRustLoaded);
  late CodecTestEnv env;

  setUp(() async {
    env = CodecTestEnv();
    await env.setUp();
  });

  tearDown(() => env.tearDown());

  group('SignalCodec.decode plaintext rejection (PRD-08)', () {
    test('forged JSON object on direct_message throws plaintextOnEncryptedType', () async {
      await expectLater(
        env.bobCodec.decode('{"text":"hi"}', senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue),
        throwsA(
          isA<EventDecodeRejected>()
              .having((EventDecodeRejected e) => e.reason, 'reason', DecodeRejectionReason.plaintextOnEncryptedType)
              .having((EventDecodeRejected e) => e.eventType, 'eventType', kEncryptedWireValue),
        ),
      );
    });

    test('forged JSON array on direct_message throws plaintextOnEncryptedType', () async {
      await expectLater(
        env.bobCodec.decode('[1,2,3]', senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue),
        throwsA(
          isA<EventDecodeRejected>().having((EventDecodeRejected e) => e.reason, 'reason', DecodeRejectionReason.plaintextOnEncryptedType),
        ),
      );
    });

    for (final String wireValue in kEncryptedWireValuesUnderTestPolicy) {
      test('forged JSON on $wireValue is rejected', () async {
        await expectLater(
          env.bobCodec.decode('{"forged":true}', senderId: kAlicePeerId, eventTypeWireValue: wireValue),
          throwsA(
            isA<EventDecodeRejected>().having(
              (EventDecodeRejected e) => e.reason,
              'reason',
              DecodeRejectionReason.plaintextOnEncryptedType,
            ),
          ),
        );
      });
    }

    test('legitimate encrypted roundtrip still works for direct_message', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'text': 'hello'};
      final Map<String, dynamic> decoded = await env.roundTrip(payload);
      expect(decoded, equals(payload));
    });
  });
}
