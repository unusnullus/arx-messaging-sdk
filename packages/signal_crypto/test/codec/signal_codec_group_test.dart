import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' show SenderKeyName;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';

/// PRD-241 §4.0 IT-3 — a [GroupDecryptionService] whose decrypt "succeeds" but
/// yields non-gzip bytes, reproducing the confirmed chain-desync mode: the group
/// SenderKeyMessage's signature (over the ciphertext, with the shared signing key)
/// passes, but the AES-CBC message key comes from a desynced ratchet chain, so the
/// plaintext is garbage that later fails gzip/JSON decoding.
class _GarbageGroupDecryptionService extends GroupDecryptionService {
  _GarbageGroupDecryptionService(SignalSenderKeyStore store) : super(senderKeyStore: store);

  @override
  Future<Uint8List> decryptBytes(Uint8List ciphertext, SenderKeyName senderKeyName) async =>
      Uint8List.fromList(utf8.encode('this is definitely not valid gzip'));
}

void main() {
  late CodecTestEnv env;

  setUp(() async {
    env = CodecTestEnv();
    await env.setUp();
  });

  tearDown(() {
    env.tearDown();
  });

  group('SignalCodec group messaging', () {
    test('group round-trip preserves the payload after SKDM distribution', () async {
      await env.distributeAliceGroupKey();

      final Map<String, dynamic> payload = <String, dynamic>{'text': 'hello group', 'n': 42};
      final Map<String, dynamic> decoded = await env.groupRoundTrip(payload);

      expect(decoded, equals(payload));
    });

    test('large group payload (>16 KB) round-trips via the off-isolate decode path', () async {
      await env.distributeAliceGroupKey();

      final String big = 'x' * (20 * 1024);
      final Map<String, dynamic> decoded = await env.groupRoundTrip(<String, dynamic>{'blob': big});

      expect(decoded['blob'], equals(big));
    });

    test('isSenderKeyMessage detects a group frame and rejects pairwise / plaintext / garbage', () async {
      await env.distributeAliceGroupKey();
      final String skBlob = await env.aliceCodec.encodeGroup(<String, dynamic>{'t': 'hi'}, groupId: kTestGroupId, selfId: kAlicePeerId);

      expect(env.aliceCodec.isSenderKeyMessage(skBlob), isTrue);
      // Plaintext JSON, non-base64, and base64 of a non-frame byte stream (a
      // SignalMessage-like version byte) must all NOT be treated as Sender-Key.
      expect(env.aliceCodec.isSenderKeyMessage('{"plain":true}'), isFalse);
      expect(env.aliceCodec.isSenderKeyMessage('not base64 @@@'), isFalse);
      expect(env.aliceCodec.isSenderKeyMessage(base64Encode(<int>[0x33, 0x0A, 0x0B])), isFalse);
    });

    test('encodeGroup emits an opaque blob (not the plaintext JSON)', () async {
      await env.distributeAliceGroupKey();

      final String encoded = await env.aliceCodec.encodeGroup(
        <String, dynamic>{'secret': 'value'},
        groupId: kTestGroupId,
        selfId: kAlicePeerId,
      );

      expect(encoded, isNotEmpty);
      expect(encoded.contains('secret'), isFalse);
    });

    test('hasGroupSenderKey reflects whether this device built its key', () async {
      expect(await env.aliceCodec.hasGroupSenderKey(groupId: kTestGroupId, selfId: kAlicePeerId), isFalse);
      await env.aliceCodec.buildGroupDistributionMessage(groupId: kTestGroupId, selfId: kAlicePeerId);
      expect(await env.aliceCodec.hasGroupSenderKey(groupId: kTestGroupId, selfId: kAlicePeerId), isTrue);
    });

    test('decodeGroup before processing the sender SKDM throws DecryptionFailure', () async {
      // Alice has her own key and encodes, but Bob never processed her SKDM.
      await env.aliceCodec.buildGroupDistributionMessage(groupId: kTestGroupId, selfId: kAlicePeerId);
      final String encoded = await env.aliceCodec.encodeGroup(<String, dynamic>{'a': 1}, groupId: kTestGroupId, selfId: kAlicePeerId);

      expect(() => env.bobCodec.decodeGroup(encoded, senderId: kAlicePeerId), throwsA(isA<DecryptionFailure>()));
    });

    test('a group decode failure carries the cleartext groupId (PRD-241 IT-0)', () async {
      // Alice encodes; Bob has never processed her SKDM → decode fails, and the
      // failure must carry the group id (parsed from the cleartext frame) so the
      // app can place a group placeholder and send a group_key_nack.
      await env.aliceCodec.buildGroupDistributionMessage(groupId: kTestGroupId, selfId: kAlicePeerId);
      final String encoded = await env.aliceCodec.encodeGroup(<String, dynamic>{'a': 1}, groupId: kTestGroupId, selfId: kAlicePeerId);

      await expectLater(
        () => env.bobCodec.decodeGroup(encoded, senderId: kAlicePeerId),
        throwsA(isA<DecryptionFailure>().having((DecryptionFailure e) => e.groupId, 'groupId', kTestGroupId)),
      );
    });

    test('a post-decrypt failure surfaces a TYPED group failure carrying the groupId (PRD-241 §4.0 IT-3)', () async {
      // Alice builds + shares her key so encodeGroup emits a real, correctly-framed
      // blob (the groupId travels in the cleartext frame).
      await env.distributeAliceGroupKey();
      final String blob = await env.aliceCodec.encodeGroup(<String, dynamic>{'x': 1}, groupId: kTestGroupId, selfId: kAlicePeerId);

      // Bob "decrypts" to garbage → gzip/JSON parsing fails AFTER the frame parsed.
      // decodeGroup must surface a typed group DecryptionFailure carrying the
      // groupId, NOT let the raw FormatException escape untyped to the pipe's
      // generic error path (which would retry it forever, silently → the loss bug).
      final SignalCodec bobGarbage = SignalCodec(
        encryptionService: SignalEncryptionService(protocolStore: env.bobStore),
        decryptionService: SignalDecryptionService(protocolStore: env.bobStore, eventSink: env.bobEventStream),
        compressionService: CompressionService(),
        preKeyProvider: env.bobProvider,
        encryptionPolicy: kTestPolicy,
        eventSink: env.bobEventStream,
        sessionService: env.bobSessionService,
        groupEncryptionService: GroupEncryptionService(senderKeyStore: env.bobSenderKeyStore),
        groupDecryptionService: _GarbageGroupDecryptionService(env.bobSenderKeyStore),
        skdmService: SkdmService(senderKeyStore: env.bobSenderKeyStore),
      );

      await expectLater(
        () => bobGarbage.decodeGroup(blob, senderId: kAlicePeerId),
        throwsA(isA<DecryptionFailure>().having((DecryptionFailure e) => e.groupId, 'groupId', kTestGroupId)),
      );
    });

    test('group methods throw StateError when the codec lacks group services', () {
      final SignalCodec plainCodec = SignalCodec(
        encryptionService: SignalEncryptionService(protocolStore: env.aliceStore),
        decryptionService: SignalDecryptionService(protocolStore: env.aliceStore),
        compressionService: CompressionService(),
        preKeyProvider: env.aliceProvider,
        encryptionPolicy: kTestPolicy,
        eventSink: env.aliceEventStream,
        sessionService: env.aliceSessionService,
      );

      expect(
        () => plainCodec.encodeGroup(<String, dynamic>{'a': 1}, groupId: kTestGroupId, selfId: kAlicePeerId),
        throwsA(isA<StateError>()),
      );
      expect(() => plainCodec.buildGroupDistributionMessage(groupId: kTestGroupId, selfId: kAlicePeerId), throwsA(isA<StateError>()));
    });
  });
}
