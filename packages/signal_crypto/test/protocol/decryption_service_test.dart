import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
// ignore: implementation_imports
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import 'signal_test_helper.dart';

void main() {
  group('SignalDecryptionService', () {
    test('decrypt PreKeySignalMessage returns correct plaintext', () async {
      final SignalSessionPair pair = await createSessionPair();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final Uint8List plaintext = Uint8List.fromList(utf8.encode('hello bob'));
      final CiphertextMessage encrypted = await aliceCipher.encrypt(plaintext);

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, allowIdentityRotation: false);
      final DecryptionResult result = await bobDecryptor.decryptBytes(encrypted.serialize(), pair.aliceAddress);

      expect(String.fromCharCodes(result.bytes), equals('hello bob'));
      expect(result.sessionRegenerated, isTrue);
      expect(result.senderRegistrationId, equals('alice'));
    });

    test('decrypt SignalMessage returns correct plaintext', () async {
      final SignalSessionPair pair = await createSessionPair();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);

      // First message: PreKeySignalMessage (establishes session on Bob's side)
      final CiphertextMessage firstMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('init')));
      await bobCipher.decrypt(PreKeySignalMessage(firstMsg.serialize()));

      // Bob replies — establishes ratchet in both directions
      final CiphertextMessage bobReply = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('ack')));
      await aliceCipher.decryptFromSignal(SignalMessage.fromSerialized(bobReply.serialize()));

      // Second message from Alice: regular SignalMessage
      final CiphertextMessage secondMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('second')));

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, allowIdentityRotation: false);
      final DecryptionResult result = await bobDecryptor.decryptBytes(secondMsg.serialize(), pair.aliceAddress);

      expect(String.fromCharCodes(result.bytes), equals('second'));
      expect(result.sessionRegenerated, isFalse);
    });

    test('decrypt corrupted ciphertext throws', () async {
      final SignalSessionPair pair = await createSessionPair();

      // Establish full session
      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);
      final CiphertextMessage firstMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('init')));
      await bobCipher.decrypt(PreKeySignalMessage(firstMsg.serialize()));
      final CiphertextMessage bobReply = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('ack')));
      await aliceCipher.decryptFromSignal(SignalMessage.fromSerialized(bobReply.serialize()));

      final CiphertextMessage validMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('test')));
      final Uint8List corrupted = Uint8List.fromList(validMsg.serialize());
      // Corrupt several bytes in the payload area
      for (int i = corrupted.length - 5; i < corrupted.length; i++) {
        corrupted[i] = corrupted[i] ^ 0xFF;
      }

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore);

      expect(() => bobDecryptor.decryptBytes(corrupted, pair.aliceAddress), throwsA(anything));
    });

    test('PreKeySignalMessage from a re-registered peer (stale identity in store) decrypts after identity rotation', () async {
      // Simulates: peer A wiped & restored their account → fresh IdentityKeyPair.
      // B still has the OLD identity for A. The first PreKeySignalMessage from
      // restored A must transparently rotate the stored identity and succeed.
      final SignalSessionPair pair = await createSessionPair();

      // Pre-seed Bob's store with a STALE identity for Alice's address (from
      // a previous incarnation of Alice). createSessionPair has not stored
      // Alice's identity on Bob's side yet — Bob first sees Alice when he
      // decrypts her PreKeySignalMessage.
      final IdentityKey staleAliceKey = generateIdentityKeyPair().getPublicKey();
      await pair.bobStore.saveIdentity(pair.aliceAddress, staleAliceKey);

      // Sanity: stale key !== Alice's real (current) key.
      final IdentityKey realAliceKey = (await pair.aliceStore.getIdentityKeyPair()).getPublicKey();
      expect(realAliceKey.serialize(), isNot(equals(staleAliceKey.serialize())));

      // Alice encrypts → PreKeySignalMessage carrying Alice's REAL identity.
      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final CiphertextMessage encrypted = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('hello after restore')));

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore);
      final DecryptionResult result = await bobDecryptor.decryptBytes(encrypted.serialize(), pair.aliceAddress);

      expect(String.fromCharCodes(result.bytes), equals('hello after restore'));
      expect(result.sessionRegenerated, isTrue);

      // Identity should have been rotated to Alice's real key.
      final IdentityKey? storedAfter = await pair.bobStore.getIdentity(pair.aliceAddress);
      expect(storedAfter, isNotNull);
      expect(storedAfter!.serialize(), equals(realAliceKey.serialize()));
    });

    for (final bool existingSession in <bool>[false, true]) {
      test('refused identity remains untrusted and preserves state (existing session: $existingSession)', () async {
        final SignalSessionPair pair = await createSessionPair();
        final IdentityKey pinned = (await pair.aliceStore.getIdentityKeyPair()).getPublicKey();
        final SessionCipher originalCipher = SessionCipher(
          pair.aliceStore,
          pair.aliceStore,
          pair.aliceStore,
          pair.aliceStore,
          pair.bobAddress,
        );
        if (existingSession) {
          final CiphertextMessage initial = await originalCipher.encrypt(Uint8List.fromList(utf8.encode('original session')));
          await SignalDecryptionService(protocolStore: pair.bobStore).decryptBytes(initial.serialize(), pair.aliceAddress);
        } else {
          await pair.bobStore.saveIdentity(pair.aliceAddress, pinned);
        }
        final Uint8List before = (await pair.bobStore.loadSession(pair.aliceAddress)).serialize();
        final PreKeyRecord freshPreKey = generatePreKeys(42, 1).single;
        await pair.bobStore.storePreKey(42, freshPreKey);
        final IdentityKeyPair bobIdentity = await pair.bobStore.getIdentityKeyPair();
        // libsignal's verifier mutates its input signature; use a fresh bundle
        // for this second initiator rather than reusing createSessionPair's.
        final SignedPreKeyRecord signed = generateSignedPreKey(bobIdentity, 23);
        await pair.bobStore.storeSignedPreKey(23, signed);
        final InMemoryProtocolStore replacement = InMemoryProtocolStore(identityKeyPair: generateIdentityKeyPair(), localAddressId: 123);
        await SessionBuilder(replacement, replacement, replacement, replacement, pair.bobAddress).processPreKeyBundle(
          PreKeyBundle(
            await pair.bobStore.getLocalRegistrationId(),
            1,
            42,
            freshPreKey.getKeyPair().publicKey,
            23,
            signed.getKeyPair().publicKey,
            signed.signature,
            bobIdentity.getPublicKey(),
          ),
        );
        final SessionCipher cipher = SessionCipher(replacement, replacement, replacement, replacement, pair.bobAddress);
        final CiphertextMessage encrypted = await cipher.encrypt(Uint8List.fromList(utf8.encode('untrusted payload')));
        final List<CryptoEvent> events = <CryptoEvent>[];
        final SignalDecryptionService decryptor = SignalDecryptionService(
          protocolStore: pair.bobStore,
          eventSink: _TestEventSink(events),
          allowIdentityRotation: false,
        );

        await expectLater(decryptor.decryptBytes(encrypted.serialize(), pair.aliceAddress), throwsA(isA<UntrustedIdentityException>()));

        expect((await pair.bobStore.getIdentity(pair.aliceAddress))!.serialize(), pinned.serialize());
        expect((await pair.bobStore.loadSession(pair.aliceAddress)).serialize(), before);
        expect((await pair.bobStore.loadPreKey(42)).serialize(), freshPreKey.serialize());
        expect(events, hasLength(1));
        expect((events.single as PeerSecureChannelDecryptFailed).kind, DecryptFailureKind.untrustedIdentity);
      });
    }

    test('PreKey path: when retry after identity rotation also fails, the error propagates and no refresh event is emitted', () async {
      final SignalSessionPair pair = await createSessionPair();

      // Move Bob's keys into a wrapper store whose `isTrustedIdentity`
      // is permanently false. We seed the wrapper with the same identity
      // pair and sub-store contents Bob already has so libsignal can
      // still find his pre-keys when (eventually) the trust check would
      // pass — except that here it never passes.
      final IdentityKeyPair bobIdentity = await pair.bobStore.getIdentityKeyPair();
      final int bobLocalRegId = await pair.bobStore.getLocalRegistrationId();
      final _AlwaysUntrustedProtocolStore wrappedBobStore = _AlwaysUntrustedProtocolStore(
        identityKeyPair: bobIdentity,
        localAddressId: bobLocalRegId,
      );

      // Copy Bob's signed pre-key + one-time pre-key from the original
      // store so the message's identifiers resolve.
      // (createSessionPair stored exactly one signed pre-key id 22 and
      // one pre-key id 31337 — load them by id.)
      final SignedPreKeyRecord bobSignedPreKey = await pair.bobStore.loadSignedPreKey(22);
      await wrappedBobStore.storeSignedPreKey(22, bobSignedPreKey);
      final PreKeyRecord bobOneTimePreKey = await pair.bobStore.loadPreKey(31337);
      await wrappedBobStore.storePreKey(31337, bobOneTimePreKey);

      // Alice produces a real PreKey message addressed to Bob.
      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final CiphertextMessage encrypted = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('hello')));

      // Wire a sink that captures emitted events so we can assert that
      // PeerSecureChannelRefreshed is NOT fired on the failing retry path.
      final List<CryptoEvent> emittedEvents = <CryptoEvent>[];
      final _TestEventSink sink = _TestEventSink(emittedEvents);

      final SignalDecryptionService decryptor = SignalDecryptionService(protocolStore: wrappedBobStore, eventSink: sink);

      await expectLater(decryptor.decryptBytes(encrypted.serialize(), pair.aliceAddress), throwsA(isA<UntrustedIdentityException>()));

      // Identity rotation IS attempted: the store records Alice's identity.
      final IdentityKey? rotated = await wrappedBobStore.getIdentity(pair.aliceAddress);
      expect(rotated, isNotNull, reason: 'saveIdentity is called even when retry fails');

      // No refresh event is emitted because the retry threw.
      await Future<void>.delayed(Duration.zero);
      expect(emittedEvents.whereType<PeerSecureChannelRefreshed>(), isEmpty);
      expect(emittedEvents.whereType<PeerSecureChannelDecryptFailed>(), hasLength(1));
      expect((emittedEvents.single as PeerSecureChannelDecryptFailed).peerId, equals('alice'));
    });

    test('PreKeySignalMessage decrypts on a fresh store with no prior session (post-restore scenario)', () async {
      // Simulates: A reinstalled (fresh store, no sessions). B resets session,
      // builds a new one from A's new pre-keys, and sends a PreKeySignalMessage.
      // A's decryptBytes must fall back from SignalMessage (NoSessionException)
      // to PreKeySignalMessage and succeed.
      final SignalSessionPair pair = await createSessionPair();

      // Alice encrypts for Bob → this is a PreKeySignalMessage (first message after session build).
      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final CiphertextMessage encrypted = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('after restore')));
      expect(encrypted.getType(), equals(CiphertextMessage.prekeyType));

      // Bob's store has no session with Alice (fresh install).
      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore);
      final DecryptionResult result = await bobDecryptor.decryptBytes(encrypted.serialize(), pair.aliceAddress);

      expect(String.fromCharCodes(result.bytes), equals('after restore'));
      expect(result.sessionRegenerated, isTrue);
    });

    test('decrypt with wrong session throws and emits PeerSecureChannelDecryptFailed', () async {
      final SignalSessionPair pair = await createSessionPair();

      // Establish full bidirectional session so Alice sends regular SignalMessages
      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);
      final CiphertextMessage firstMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('init')));
      await bobCipher.decrypt(PreKeySignalMessage(firstMsg.serialize()));
      final CiphertextMessage bobReply = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('ack')));
      await aliceCipher.decryptFromSignal(SignalMessage.fromSerialized(bobReply.serialize()));

      // Now Alice sends a regular SignalMessage (not PreKeySignalMessage)
      final CiphertextMessage regularMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('hello')));

      // Create a completely separate store with no session to Alice
      final InMemoryProtocolStore unrelatedStore = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );
      final List<CryptoEvent> emittedEvents = <CryptoEvent>[];
      final _TestEventSink sink = _TestEventSink(emittedEvents);
      final SignalDecryptionService wrongDecryptor = SignalDecryptionService(protocolStore: unrelatedStore, eventSink: sink);

      await expectLater(wrongDecryptor.decryptBytes(regularMsg.serialize(), pair.aliceAddress), throwsA(anything));
      await Future<void>.delayed(Duration.zero);
      expect(emittedEvents.whereType<PeerSecureChannelDecryptFailed>(), hasLength(1));
      expect((emittedEvents.single as PeerSecureChannelDecryptFailed).peerId, equals('alice'));
    });

    test('DuplicateMessageException does not emit PeerSecureChannelDecryptFailed', () async {
      final SignalSessionPair pair = await createSessionPair();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);
      final CiphertextMessage firstMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('init')));
      await bobCipher.decrypt(PreKeySignalMessage(firstMsg.serialize()));
      final CiphertextMessage bobReply = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('ack')));
      await aliceCipher.decryptFromSignal(SignalMessage.fromSerialized(bobReply.serialize()));

      final CiphertextMessage regularMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('dup-test')));
      final Uint8List ciphertext = regularMsg.serialize();

      final List<CryptoEvent> emittedEvents = <CryptoEvent>[];
      final _TestEventSink sink = _TestEventSink(emittedEvents);
      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: sink);

      await bobDecryptor.decryptBytes(ciphertext, pair.aliceAddress);
      await expectLater(bobDecryptor.decryptBytes(ciphertext, pair.aliceAddress), throwsA(isA<DuplicateMessageException>()));
      await Future<void>.delayed(Duration.zero);
      expect(emittedEvents.whereType<PeerSecureChannelDecryptFailed>(), isEmpty);
    });

    test('DuplicateMessageException on the PreKeySignalMessage branch does not emit PeerSecureChannelDecryptFailed', () async {
      // PRD-235 IT-1 — a requeued/replayed PreKeySignalMessage decrypts on the
      // fallback branch the first time, then throws DuplicateMessageException on
      // replay. That is a benign replay (the exact failure mode the requeue
      // storm manufactures), NOT a broken session, so it must NOT emit a
      // decrypt-failed event — which would trigger a destructive heal. Before
      // the fix the PreKey branch emitted unconditionally (the SignalMessage
      // branch already had this guard).
      final SignalSessionPair pair = await createSessionPair();

      // Alice's first message is a PreKeySignalMessage.
      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final CiphertextMessage prekeyMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('hello via prekey')));
      expect(prekeyMsg.getType(), equals(CiphertextMessage.prekeyType));
      final Uint8List ciphertext = prekeyMsg.serialize();

      final List<CryptoEvent> emittedEvents = <CryptoEvent>[];
      final _TestEventSink sink = _TestEventSink(emittedEvents);
      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: sink);

      // First decrypt establishes the session via the PreKey fallback branch.
      final DecryptionResult first = await bobDecryptor.decryptBytes(ciphertext, pair.aliceAddress);
      expect(first.sessionRegenerated, isTrue);

      // Replay the exact same PreKeySignalMessage → DuplicateMessageException on
      // the PreKey fallback branch.
      await expectLater(bobDecryptor.decryptBytes(ciphertext, pair.aliceAddress), throwsA(isA<DuplicateMessageException>()));
      await Future<void>.delayed(Duration.zero);
      expect(
        emittedEvents.whereType<PeerSecureChannelDecryptFailed>(),
        isEmpty,
        reason: 'a duplicate on the PreKey branch must not trigger heal (PRD-235 IT-1)',
      );
    });
  });
}

/// A wrapper around [InMemoryProtocolStore] whose trust check always fails.
/// Used to simulate a store that, even after `saveIdentity`, refuses to
/// trust the rotated key on the retry. This forces the second
/// `cipher.decrypt` inside the PreKey rotation path to throw
/// `UntrustedIdentityException` again.
class _AlwaysUntrustedProtocolStore extends InMemoryProtocolStore {
  _AlwaysUntrustedProtocolStore({required super.identityKeyPair, required super.localAddressId});

  @override
  Future<bool> isTrustedIdentity(SignalProtocolAddress address, IdentityKey? identityKey, Direction direction) async => false;
}

/// Captures emitted [CryptoEvent]s for assertion in tests.
class _TestEventSink implements CryptoEventSink {
  _TestEventSink(this._events);
  final List<CryptoEvent> _events;

  @override
  void add(CryptoEvent event) => _events.add(event);
}
