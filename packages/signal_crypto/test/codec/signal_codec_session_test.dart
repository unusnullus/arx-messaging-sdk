import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;

void main() {
  setUpAll(ensureSignalRustLoaded);
  late CodecTestEnv env;

  setUp(() async {
    env = CodecTestEnv();
    await env.setUp();
  });

  tearDown(() => env.tearDown());

  group('SignalCodec session management', () {
    test('first encode to new peer triggers session establishment', () async {
      final SignalAddressParser parser = SignalAddressParser();
      final bool before = await env.aliceSessionService.hasSession(parser.parse(kBobPeerId));
      expect(before, isFalse);

      await env.aliceCodec.encode(<String, dynamic>{'msg': 'hello'}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);

      final bool after = await env.aliceSessionService.hasSession(parser.parse(kBobPeerId));
      expect(after, isTrue);
    });

    test('second encode to same peer reuses session (no PreKeyProvider call)', () async {
      await env.aliceCodec.encode(<String, dynamic>{'msg': '1'}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);
      expect(env.aliceProvider.fetchCount, equals(1));

      await env.aliceCodec.encode(<String, dynamic>{'msg': '2'}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);
      expect(env.aliceProvider.fetchCount, equals(1));
    });

    test('session establishment failure propagates as SessionNotEstablished', () async {
      final CodecTestEnv failEnv = CodecTestEnv();
      await failEnv.setUp(alicePreKeyProviderOverride: FailingPreKeyProvider());
      addTearDown(failEnv.tearDown);

      await expectLater(
        failEnv.aliceCodec.encode(<String, dynamic>{'msg': 'hello'}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue),
        throwsA(isA<SessionNotEstablished>().having((SessionNotEstablished e) => e.peerId, 'peerId', equals(kBobPeerId))),
      );
    });
  });
}
