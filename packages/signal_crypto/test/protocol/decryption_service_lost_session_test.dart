import 'dart:convert';
import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/src/facade_impl/signal_crypto_event_stream.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import 'signal_test_helper.dart';
import '../support/signal_test_peer.dart';

/// AM-968 — the ESTABLISHED-PEER half of the no-session reclassification.
///
/// The field shape (4.3.1+589): Alice holds a live session with Bob and keeps
/// sending ordinary whisper messages, but Bob's store has no session for her at
/// all. The SignalMessage path throws NoSession, the PreKey fallback cannot even
/// parse a whisper ("invalid tag (zero)"), and that raw protobuf error used to
/// classify `malformed`: retried against the same empty store, quarantined, never
/// healed. Every message Alice sent became a placeholder on Bob's side and an
/// "ARX / New message" push, until Bob happened to write to her first.
///
/// The recovery test then walks the whole repair the way the app runs it: Bob
/// rebuilds an outbound session from Alice's fresh bundle and sends the heal-ping
/// (a PreKeySignalMessage), Alice adopts it, and her resend of the lost content
/// is encrypted under that NEW session — which is why Layer-B resends re-encrypt
/// from plaintext instead of replaying the original ciphertext.
void main() {
  setUpAll(ensureSignalRustLoaded);

  /// Alice ↔ Bob with the session established in both directions, so Alice's
  /// next message is an ordinary whisper rather than a PreKeySignalMessage.
  Future<({SignalSessionPair pair, SessionCipher aliceCipher})> establishedPair() async {
    final SignalSessionPair pair = await createSessionPair();
    final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
    final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);

    final CiphertextMessage init = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('init')));
    await bobCipher.decrypt(PreKeySignalMessage(init.serialize()));
    final CiphertextMessage ack = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('ack')));
    await aliceCipher.decryptFromSignal(SignalMessage.fromSerialized(ack.serialize()));
    return (pair: pair, aliceCipher: aliceCipher);
  }

  /// A fresh pre-key bundle for Alice, as Bob's heal would fetch it from `/prekey`.
  Future<PreKeyBundle> publishAliceBundle(InMemoryProtocolStore aliceStore) async {
    final IdentityKeyPair identity = await aliceStore.getIdentityKeyPair();
    final ECKeyPair preKey = Curve.generateKeyPair();
    final ECKeyPair signedPreKey = Curve.generateKeyPair();
    final Uint8List signature = Curve.calculateSignature(identity.getPrivateKey(), signedPreKey.publicKey.serialize());
    const int preKeyId = 4242;
    const int signedPreKeyId = 7;
    await aliceStore.storePreKey(preKeyId, PreKeyRecord(preKeyId, preKey));
    await aliceStore.storeSignedPreKey(
      signedPreKeyId,
      SignedPreKeyRecord(signedPreKeyId, Int64(DateTime.now().millisecondsSinceEpoch), signedPreKey, signature),
    );
    return withKyberPreKey(
      PreKeyBundle(
        await aliceStore.getLocalRegistrationId(),
        kSignalDeviceId,
        preKeyId,
        preKey.publicKey,
        signedPreKeyId,
        signedPreKey.publicKey,
        signature,
        identity.getPublicKey(),
      ),
      await publishKyberPreKey(aliceStore),
    );
  }

  group('SignalDecryptionService — lost-session reclassification (AM-968)', () {
    test('a whisper from an established peer with NO stored session → LostSessionException + kind=lostSession', () async {
      final ({SignalSessionPair pair, SessionCipher aliceCipher}) setup = await establishedPair();
      final SignalSessionPair pair = setup.pair;
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();

      final CiphertextMessage whisper = await setup.aliceCipher.encrypt(Uint8List.fromList(utf8.encode('lost')));
      expect(whisper.getType(), CiphertextMessage.whisperType, reason: 'precondition: an ordinary whisper, not an X3DH initiator');

      // Bob loses his half; Alice keeps hers.
      await pair.bobStore.deleteSession(pair.aliceAddress);

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);
      final List<CryptoEvent> events = <CryptoEvent>[];
      eventStream.events.listen(events.add);

      await expectLater(
        () => bobDecryptor.decryptBytes(Uint8List.fromList(whisper.serialize()), pair.aliceAddress),
        throwsA(isA<LostSessionException>()),
      );

      await Future<void>.delayed(Duration.zero);
      final Iterable<PeerSecureChannelDecryptFailed> failed = events.whereType<PeerSecureChannelDecryptFailed>();
      expect(failed, hasLength(1));
      expect(
        failed.first.kind,
        DecryptFailureKind.lostSession,
        reason: 'malformed is retried to death and never healed; lostSession quarantines and heals',
      );

      eventStream.dispose();
    });

    test('after the heal-ping, the sender re-encrypts the lost content under the NEW session and it decodes', () async {
      final ({SignalSessionPair pair, SessionCipher aliceCipher}) setup = await establishedPair();
      final SignalSessionPair pair = setup.pair;
      final SignalCryptoEventStreamImpl bobEvents = SignalCryptoEventStreamImpl();
      final SignalCryptoEventStreamImpl aliceEvents = SignalCryptoEventStreamImpl();
      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: bobEvents);
      final SignalDecryptionService aliceDecryptor = SignalDecryptionService(protocolStore: pair.aliceStore, eventSink: aliceEvents);

      // 1. Alice sends on the old session; Bob has lost it.
      final CiphertextMessage original = await setup.aliceCipher.encrypt(Uint8List.fromList(utf8.encode('lost content')));
      await pair.bobStore.deleteSession(pair.aliceAddress);
      await expectLater(
        () => bobDecryptor.decryptBytes(Uint8List.fromList(original.serialize()), pair.aliceAddress),
        throwsA(isA<LostSessionException>()),
      );

      // 2. The heal: Bob rebuilds from Alice's fresh bundle and sends the
      //    heal-ping, which is an X3DH initiator.
      await SessionBuilder(
        pair.bobStore,
        pair.bobStore,
        pair.bobStore,
        pair.bobStore,
        pair.aliceAddress,
      ).processPreKeyBundle(await publishAliceBundle(pair.aliceStore));
      final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);
      final CiphertextMessage healPing = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('{"nack":[]}')));
      expect(healPing.getType(), CiphertextMessage.prekeyType);

      // 3. Alice, who still holds the old session, adopts the new one through the
      //    real decrypt path.
      final DecryptionResult adopted = await aliceDecryptor.decryptBytes(Uint8List.fromList(healPing.serialize()), pair.bobAddress);
      expect(adopted.sessionRegenerated, isTrue, reason: 'the heal-ping must replace the session Alice encrypts with');

      // 4. Replaying the ORIGINAL ciphertext still cannot decode — it is bound to
      //    the old session Bob no longer has. Only a fresh encryption recovers it.
      //
      //    libsignal's failed decrypt mutates the SessionRecord it loaded (its
      //    `SessionState.fromSessionState` is a shallow copy) without storing it.
      //    The production stores deserialize on every load, so the failed attempt
      //    never reaches Bob's session; this in-memory store hands back the live
      //    object, so restore the snapshot to keep the test faithful to SQLite.
      final Uint8List bobSession = (await pair.bobStore.loadSession(pair.aliceAddress)).serialize();
      await expectLater(() => bobDecryptor.decryptBytes(Uint8List.fromList(original.serialize()), pair.aliceAddress), throwsA(anything));
      await pair.bobStore.storeSession(pair.aliceAddress, SessionRecord.fromSerialized(bobSession));

      // 5. The Layer-B resend: Alice re-encrypts the same plaintext. It goes out
      //    as a whisper on the NEW session and Bob decodes it.
      final CiphertextMessage resend = await SessionCipher(
        pair.aliceStore,
        pair.aliceStore,
        pair.aliceStore,
        pair.aliceStore,
        pair.bobAddress,
      ).encrypt(Uint8List.fromList(utf8.encode('lost content')));
      expect(resend.getType(), CiphertextMessage.whisperType, reason: 'Alice answers the adopted session, she does not start another');
      final DecryptionResult recovered = await bobDecryptor.decryptBytes(Uint8List.fromList(resend.serialize()), pair.aliceAddress);
      expect(utf8.decode(recovered.bytes), 'lost content');

      bobEvents.dispose();
      aliceEvents.dispose();
    });

    test('a PreKeySignalMessage from a peer with no session is NOT lostSession (first contact decodes)', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();
      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);

      // The other NoSession shape: the bytes ARE an X3DH initiator, so the PreKey
      // fallback parses them and builds the session. Nothing is lost here.
      final CiphertextMessage first = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('hello')));
      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);
      final List<CryptoEvent> events = <CryptoEvent>[];
      eventStream.events.listen(events.add);

      final DecryptionResult result = await bobDecryptor.decryptBytes(Uint8List.fromList(first.serialize()), pair.aliceAddress);
      expect(utf8.decode(result.bytes), 'hello');

      await Future<void>.delayed(Duration.zero);
      expect(events.whereType<PeerSecureChannelDecryptFailed>(), isEmpty);

      eventStream.dispose();
    });
  });
}
