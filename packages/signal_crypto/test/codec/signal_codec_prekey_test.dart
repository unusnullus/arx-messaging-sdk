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

  group('SignalCodec PreKey handling', () {
    test('PreKeySignalMessage detected and decrypted correctly', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'text': 'first message ever'};

      // First message from Alice to Bob → PreKeySignalMessage
      final Map<String, dynamic> decoded = await env.roundTrip(payload);
      expect(decoded, equals(payload));
    });

    test('SignalMessage detected and decrypted (no refresh event)', () async {
      // Alice → Bob (PreKeySignalMessage — establishes session on both sides)
      await env.roundTrip(<String, dynamic>{'msg': 'init'});

      // Bob → Alice (clears Alice's pending pre-key acknowledgment)
      final String bobEncoded = await env.bobCodec.encode(
        <String, dynamic>{'msg': 'ack'},
        recipientId: kAlicePeerId,
        eventTypeWireValue: kEncryptedWireValue,
      );
      await env.aliceCodec.decode(bobEncoded, senderId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);

      final List<CryptoEvent> bobEvents = <CryptoEvent>[];
      env.bobEventStream.events.listen(bobEvents.add);

      // Now Alice → Bob produces a regular SignalMessage (no PreKey)
      final Map<String, dynamic> payload = <String, dynamic>{'msg': 'second'};
      final Map<String, dynamic> decoded = await env.roundTrip(payload);
      expect(decoded, equals(payload));

      await Future<void>.delayed(Duration.zero);
      expect(bobEvents.whereType<PeerSecureChannelRefreshed>(), isEmpty);
    });

    test('corrupted ciphertext throws DecryptionFailure and emits PeerSecureChannelDecryptFailed (PRD-203)', () async {
      final List<CryptoEvent> bobEvents = <CryptoEvent>[];
      env.bobEventStream.events.listen(bobEvents.add);

      await expectLater(
        env.bobCodec.decode('AAAQEA==', senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue),
        throwsA(isA<DecryptionFailure>()),
      );

      await Future<void>.delayed(Duration.zero);
      // PRD-203 — a terminal decrypt failure is the heal trigger. The codec
      // must surface exactly one decrypt-failed event for the sender.
      expect(bobEvents.whereType<PeerSecureChannelDecryptFailed>(), hasLength(1));
      expect((bobEvents.whereType<PeerSecureChannelDecryptFailed>().first).peerId, equals(kAlicePeerId));
    });

    test('PreKey decode emits PeerSecureChannelRefreshed via codec event sink', () async {
      final List<CryptoEvent> bobEvents = <CryptoEvent>[];
      env.bobEventStream.events.listen(bobEvents.add);

      // First message triggers PreKey processing
      await env.roundTrip(<String, dynamic>{'msg': 'hello'});

      await Future<void>.delayed(Duration.zero);
      expect(bobEvents, hasLength(1));
      expect(bobEvents.first, isA<PeerSecureChannelRefreshed>());
      expect((bobEvents.first as PeerSecureChannelRefreshed).peerId, equals(kAlicePeerId));
    });
  });
}
