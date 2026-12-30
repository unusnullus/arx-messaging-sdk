import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;
import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';

/// AM-5664: a message over the size limit is refused for good, and what follows it decodes.
void main() {
  setUpAll(ensureSignalRustLoaded);
  late CodecTestEnv env;

  setUp(() async {
    env = CodecTestEnv();
    await env.setUp();
  });

  tearDown(() => env.tearDown());

  Future<String> encode(String text) =>
      env.aliceCodec.encode(<String, dynamic>{'text': text}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);

  final Matcher refusedAsTooLarge = throwsA(
    isA<EventDecodeRejected>().having((EventDecodeRejected e) => e.reason, 'reason', DecodeRejectionReason.tooLarge),
  );

  test('decode refuses it, and the next message decodes', () async {
    final String tooLarge = await encode('a' * kMaxUnpackedBytes);
    final String next = await encode('next');

    await expectLater(env.bobCodec.decode(tooLarge, senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue), refusedAsTooLarge);

    final Map<String, dynamic> payload = await env.bobCodec.decode(next, senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue);
    expect(payload['text'], 'next');
  });

  test('a type that is not encrypted is held to it too', () async {
    final String tooLarge = await env.aliceCodec.encode(
      <String, dynamic>{'text': 'a' * kMaxUnpackedBytes},
      recipientId: kBobPeerId,
      eventTypeWireValue: kPlaintextWireValue,
    );
    await expectLater(env.bobCodec.decode(tooLarge, senderId: kAlicePeerId, eventTypeWireValue: kPlaintextWireValue), refusedAsTooLarge);
  });
}
