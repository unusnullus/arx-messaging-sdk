import 'dart:convert';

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

  group('SignalCodec.decode', () {
    test('encrypted event returns correct plaintext map', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'text': 'hello from alice', 'ts': 1234567890};

      final Map<String, dynamic> decoded = await env.roundTrip(payload);
      expect(decoded, equals(payload));
    });

    test('plaintext event returns correct map (no decryption)', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'ack': true, 'eventId': 'abc123'};

      final Map<String, dynamic> decoded = await env.roundTrip(payload, eventType: kPlaintextWireValue);
      expect(decoded, equals(payload));
    });

    test('failure throws DecryptionFailure (not libsignal exception)', () async {
      final String garbage = base64Encode(<int>[1, 2, 3, 4, 5, 6, 7, 8]);

      await expectLater(
        env.bobCodec.decode(garbage, senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue),
        throwsA(isA<DecryptionFailure>().having((DecryptionFailure e) => e.peerId, 'peerId', equals(kAlicePeerId))),
      );
    });

    test('empty wire payload throws EventDecodeRejected(emptyPayload)', () async {
      final Matcher emptyPayloadMatcher = throwsA(
        isA<EventDecodeRejected>().having((EventDecodeRejected e) => e.reason, 'reason', DecodeRejectionReason.emptyPayload),
      );

      await expectLater(env.bobCodec.decode('', senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue), emptyPayloadMatcher);
      await expectLater(env.bobCodec.decode('', senderId: kAlicePeerId, eventTypeWireValue: kPlaintextWireValue), emptyPayloadMatcher);
    });

    test('leading-whitespace-only wire payload throws EventDecodeRejected(emptyPayload)', () async {
      await expectLater(
        env.bobCodec.decode(' \t\n', senderId: kAlicePeerId, eventTypeWireValue: kEncryptedWireValue),
        throwsA(isA<EventDecodeRejected>().having((EventDecodeRejected e) => e.reason, 'reason', DecodeRejectionReason.emptyPayload)),
      );
    });

    test('leading-whitespace-only wire payload throws empty-payload rejection for plaintext wire type too', () async {
      await expectLater(
        env.bobCodec.decode(' \t\n', senderId: kAlicePeerId, eventTypeWireValue: kPlaintextWireValue),
        throwsA(isA<EventDecodeRejected>().having((EventDecodeRejected e) => e.reason, 'reason', DecodeRejectionReason.emptyPayload)),
      );
    });

    test('PreKey message emits PeerSecureChannelRefreshed', () async {
      final List<CryptoEvent> bobEvents = <CryptoEvent>[];
      env.bobEventStream.events.listen(bobEvents.add);

      await env.roundTrip(<String, dynamic>{'msg': 'first'});

      await Future<void>.delayed(Duration.zero);
      expect(bobEvents, hasLength(1));
      expect(bobEvents.first, isA<PeerSecureChannelRefreshed>());
      expect((bobEvents.first as PeerSecureChannelRefreshed).peerId, equals(kAlicePeerId));
    });
  });
}
