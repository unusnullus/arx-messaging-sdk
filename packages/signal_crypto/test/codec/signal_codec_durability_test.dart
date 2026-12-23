import 'dart:convert';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:test/test.dart';
import '../support/fake_identity_verifier.dart';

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

  group('SignalCodec session durability', () {
    test('decode failure throws DecryptionFailure but does NOT delete session', () async {
      // Establish session with a valid roundtrip
      await env.roundTrip(<String, dynamic>{'msg': 'valid'});

      final SignalAddressParser parser = SignalAddressParser();
      final bool sessionBefore = await env.bobSessionService.hasSession(parser.parse(kAlicePeerId));
      expect(sessionBefore, isTrue);

      // Corrupt ciphertext
      final String garbage = base64Encode(<int>[9, 8, 7, 6, 5, 4, 3, 2, 1]);
      await expectLater(
        env.bobCodec.decode(garbage, senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue),
        throwsA(isA<DecryptionFailure>()),
      );

      // Session must still exist
      final bool sessionAfter = await env.bobSessionService.hasSession(parser.parse(kAlicePeerId));
      expect(sessionAfter, isTrue);
    });

    test('after decode failure, subsequent decode with valid ciphertext succeeds', () async {
      // Message A — valid
      final String encodedA = await env.aliceCodec.encode(
        <String, dynamic>{'msg': 'A'},
        recipientId: kBobPeerId,
        eventTypeWireValue: kEncryptedWireValue,
      );

      // Message B (will be corrupted) — encode valid, then corrupt
      await env.aliceCodec.encode(<String, dynamic>{'msg': 'B'}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);

      // Message C — valid
      final String encodedC = await env.aliceCodec.encode(
        <String, dynamic>{'msg': 'C'},
        recipientId: kBobPeerId,
        eventTypeWireValue: kEncryptedWireValue,
      );

      // Decode A — ok
      final Map<String, dynamic> decodedA = await env.bobCodec.decode(
        encodedA,
        senderId: kAlicePeerId,
        eventTypeWireValue: kEncryptedWireValue,
      );
      expect(decodedA['msg'], equals('A'));

      // Decode B (corrupted) — fails
      final String corruptedB = base64Encode(<int>[0, 0, 0, 0, 0, 0, 0, 0, 0]);
      await expectLater(
        env.bobCodec.decode(corruptedB, senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue),
        throwsA(isA<DecryptionFailure>()),
      );

      // Decode C — still succeeds (session survived the failure)
      final Map<String, dynamic> decodedC = await env.bobCodec.decode(
        encodedC,
        senderId: kAlicePeerId,
        eventTypeWireValue: kEncryptedWireValue,
      );
      expect(decodedC['msg'], equals('C'));
    });

    test('10 messages, corrupt message #5, messages 6-10 still decrypt', () async {
      final List<String> encoded = <String>[];

      for (int i = 1; i <= 10; i++) {
        encoded.add(
          await env.aliceCodec.encode(<String, dynamic>{'n': i}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue),
        );
      }

      // Decode 1–4
      for (int i = 0; i < 4; i++) {
        final Map<String, dynamic> result = await env.bobCodec.decode(
          encoded[i],
          senderId: kAlicePeerId,
          eventTypeWireValue: kEncryptedWireValue,
        );
        expect(result['n'], equals(i + 1));
      }

      // Message 5: corrupt
      await expectLater(
        env.bobCodec.decode(base64Encode(<int>[255, 254, 253, 252, 251]), senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue),
        throwsA(isA<DecryptionFailure>()),
      );

      // Messages 6–10 still decrypt
      for (int i = 5; i < 10; i++) {
        final Map<String, dynamic> result = await env.bobCodec.decode(
          encoded[i],
          senderId: kAlicePeerId,
          eventTypeWireValue: kEncryptedWireValue,
        );
        expect(result['n'], equals(i + 1));
      }
    });

    test('resetPeerSession deletes session and emits PeerSecureChannelReset', () async {
      await env.aliceCodec.encode(<String, dynamic>{'msg': 'hi'}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);

      final SignalAddressParser parser = SignalAddressParser();
      expect(await env.aliceSessionService.hasSession(parser.parse(kBobPeerId)), isTrue);

      final List<CryptoEvent> events = <CryptoEvent>[];
      env.aliceEventStream.events.listen(events.add);

      await env.aliceCodec.resetPeerSession(kBobPeerId);

      expect(await env.aliceSessionService.hasSession(parser.parse(kBobPeerId)), isFalse);

      await Future<void>.delayed(Duration.zero);
      expect(events, hasLength(1));
      expect(events.first, isA<PeerSecureChannelReset>());
      expect((events.first as PeerSecureChannelReset).peerId, equals(kBobPeerId));
    });

    test('after resetPeerSession, next encode auto-establishes new session', () async {
      await env.aliceCodec.encode(<String, dynamic>{'msg': '1'}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);
      expect(env.aliceProvider.fetchCount, equals(1));

      await env.aliceCodec.resetPeerSession(kBobPeerId);

      final SignalAddressParser parser = SignalAddressParser();
      expect(await env.aliceSessionService.hasSession(parser.parse(kBobPeerId)), isFalse);

      // Fresh pre-key material for a new session
      final ParticipantKeys freshBobKeys = ParticipantKeys.generate();
      final FakePreKeyProvider freshProvider = freshBobKeys.buildProvider(oneTimePreKeyId: 99999);

      // Re-create Alice codec with fresh provider
      env.aliceCodec = SignalCodec(
        encryptionService: SignalEncryptionService(protocolStore: env.aliceStore),
        decryptionService: SignalDecryptionService(protocolStore: env.aliceStore, eventSink: env.aliceEventStream),
        compressionService: CompressionService(),
        preKeyProvider: freshProvider,
        encryptionPolicy: kTestPolicy,
        eventSink: env.aliceEventStream,
        // The fresh bundle carries a new identity key; the host accepts it.
        sessionService: SignalSessionService(protocolStore: env.aliceStore, identityVerifier: FakeIdentityVerifier()),
      );

      await env.aliceCodec.encode(<String, dynamic>{'msg': '2'}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);

      expect(freshProvider.fetchCount, equals(1));
      expect(await env.aliceSessionService.hasSession(parser.parse(kBobPeerId)), isTrue);
    });

    test('decode failure does NOT call PreKeyProvider (no auto-repair)', () async {
      await env.roundTrip(<String, dynamic>{'msg': 'valid'});

      env.bobProvider.fetchCount = 0;

      await expectLater(
        env.bobCodec.decode(base64Encode(<int>[1, 2, 3]), senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue),
        throwsA(isA<DecryptionFailure>()),
      );

      expect(env.bobProvider.fetchCount, equals(0));
    });
  });
}
