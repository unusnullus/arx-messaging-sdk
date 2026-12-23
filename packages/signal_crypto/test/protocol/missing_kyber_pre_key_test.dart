// AM-5076 — no new session is started without a Kyber prekey: the refusal is
// typed, writes nothing, spends no prekey, and leaves established classical
// sessions and the identity check as they were.
import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_messaging.dart';
import 'package:signal_crypto/src/codec/internal_session_manager.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import '../fixtures/dart_0_7_4_unanswered_session.dart';
import '../fixtures/rust_v0_74_1_classical_session.dart';
import '../support/fake_identity_verifier.dart';

const SignalProtocolAddress _bob = SignalProtocolAddress('bob', kSignalDeviceId);
const SignalProtocolAddress _carol = SignalProtocolAddress('carol', kSignalDeviceId);
const SignalProtocolAddress _dave = SignalProtocolAddress('dave', kSignalDeviceId);

InMemoryProtocolStore _store() =>
    InMemoryProtocolStore(identityKeyPair: generateIdentityKeyPair(), localAddressId: generateRegistrationId(false));

/// Bob as Carol's fixture message addresses him, without a session with her.
Future<InMemoryProtocolStore> _bobForCarol() async {
  final InMemoryProtocolStore store = InMemoryProtocolStore(
    identityKeyPair: IdentityKeyPair.fromSerialized(base64Decode(kBobIdentityKeyPair)),
    localAddressId: kBobRegistrationId,
  );
  await store.storePreKey(102, PreKeyRecord.fromBuffer(base64Decode(kBobPreKey102)));
  await store.storeSignedPreKey(1, SignedPreKeyRecord.fromSerialized(base64Decode(kBobSignedPreKey1)));
  return store;
}

/// Bob holding the classical session with Dave that he built before the upgrade.
Future<InMemoryProtocolStore> _bobWithDave() async {
  final InMemoryProtocolStore store = InMemoryProtocolStore(
    identityKeyPair: IdentityKeyPair.fromSerialized(base64Decode(kBobIdentityForDave)),
    localAddressId: 2222,
  );
  await store.storeSignedPreKey(1, SignedPreKeyRecord.fromSerialized(base64Decode(kBobSignedPreKeyForDave)));
  await store.storePreKey(201, PreKeyRecord.fromBuffer(base64Decode(kBobPreKey201)));
  await store.saveIdentity(_dave, IdentityKey.fromBytes(base64Decode(kDaveIdentityAsPinnedByBob), 0));
  await store.storeSessionBytes(_dave, base64Decode(kBobSessionWithDaveV0741));
  return store;
}

/// A peer that publishes no Kyber prekey.
class _ClassicalPeer implements PreKeyProvider {
  final IdentityKeyPair identity = generateIdentityKeyPair();
  int fetches = 0;

  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    fetches++;
    final SignedPreKeyRecord signed = generateSignedPreKey(identity, 1);
    final PreKeyRecord oneTime = generatePreKeys(fetches, 1).single;
    return RemotePreKeyData(
      publicIdentityKey: base64Encode(identity.getPublicKey().serialize()),
      publicSignedPreKey: base64Encode(signed.getKeyPair().publicKey.serialize()),
      signedPreKeySignature: base64Encode(signed.signature),
      signedPreKeyId: 1,
      publicOneTimePreKey: base64Encode(oneTime.getKeyPair().publicKey.serialize()),
      oneTimePreKeyId: oneTime.id,
    );
  }
}

class _Events implements CryptoEventSink {
  final List<CryptoEvent> values = <CryptoEvent>[];

  @override
  void add(CryptoEvent event) => values.add(event);
}

void main() {
  setUpAll(ensureSignalRustLoaded);

  group('outbound', () {
    late InMemoryProtocolStore alice;
    late _ClassicalPeer peer;
    late _Events events;
    late FakeIdentityVerifier verifier;
    late DateTime clock;
    late InternalSessionManager manager;

    setUp(() {
      alice = _store();
      peer = _ClassicalPeer();
      events = _Events();
      verifier = FakeIdentityVerifier();
      clock = DateTime.utc(2026);
      manager = InternalSessionManager(
        sessionService: SignalSessionService(protocolStore: alice, identityVerifier: verifier),
        preKeyProvider: peer,
        bundleBuilder: PreKeyBundleBuilder(),
        addressParser: SignalAddressParser(),
        eventSink: events,
        now: () => clock,
      );
    });

    test('is typed, writes nothing and tells the host which peer', () async {
      await expectLater(manager.ensureSession('bob'), throwsA(isA<MissingKyberPreKeyException>()));

      expect(await alice.containsSession(_bob), isFalse);
      expect(await alice.getIdentity(_bob), isNull);
      expect(verifier.requests, isEmpty);
      expect(events.values.whereType<PeerMissingKyberPreKey>().single.peerId, 'bob');
    });

    test('does not fetch another bundle until the retry interval has passed', () async {
      await expectLater(manager.ensureSession('bob'), throwsA(isA<MissingKyberPreKeyException>()));
      await expectLater(manager.ensureSession('bob'), throwsA(isA<MissingKyberPreKeyException>()));
      await expectLater(manager.rebuildSession('bob'), throwsA(isA<MissingKyberPreKeyException>()));
      expect(peer.fetches, 1);

      clock = clock.add(InternalSessionManager.missingKyberRetryInterval);
      await expectLater(manager.ensureSession('bob'), throwsA(isA<MissingKyberPreKeyException>()));
      expect(peer.fetches, 2);
    });

    test('a reset asks the peer again at once', () async {
      await expectLater(manager.ensureSession('bob'), throwsA(isA<MissingKyberPreKeyException>()));
      await manager.resetPeerSession('bob');
      await expectLater(manager.ensureSession('bob'), throwsA(isA<MissingKyberPreKeyException>()));
      expect(peer.fetches, 2);
    });

    test('a supplied bundle without Kyber does not stop a later fetch', () async {
      await expectLater(
        manager.ensureSessionWithBundle('bob', await peer.fetchPreKeys('bob')),
        throwsA(isA<MissingKyberPreKeyException>()),
      );
      await expectLater(manager.ensureSession('bob'), throwsA(isA<MissingKyberPreKeyException>()));
      expect(peer.fetches, 2);
    });
  });

  group('inbound', () {
    test('a refused first message writes nothing, spends no prekey and asks no verifier', () async {
      final InMemoryProtocolStore bob = await _bobForCarol();
      final FakeIdentityVerifier verifier = FakeIdentityVerifier();
      final SignalDecryptionService decryptor = SignalDecryptionService(protocolStore: bob, identityVerifier: verifier);
      final Uint8List message = base64Decode(kCarolFirstPreKeyMessage);

      await expectLater(decryptor.decryptBytes(message, _carol), throwsA(isA<MissingKyberPreKeyException>()));
      await expectLater(
        SignalSessionService(protocolStore: bob, identityVerifier: verifier).processPreKeyMessage(_carol, message),
        throwsA(isA<MissingKyberPreKeyException>()),
      );

      expect(await bob.containsPreKey(102), isTrue);
      expect(await bob.containsSession(_carol), isFalse);
      expect(await bob.getIdentity(_carol), isNull);
      expect(verifier.requests, isEmpty);
    });

    test('a changed identity on a refused message reaches no verifier and replaces nothing', () async {
      final InMemoryProtocolStore bob = await _bobForCarol();
      final IdentityKey pin = generateIdentityKeyPair().getPublicKey();
      await bob.saveIdentity(_carol, pin);
      await bob.storeSessionBytes(_carol, base64Decode(kBobSessionWithDaveV0741));
      final Uint8List session = (await bob.loadSessionBytes(_carol))!;
      final FakeIdentityVerifier verifier = FakeIdentityVerifier();

      await expectLater(
        SignalDecryptionService(
          protocolStore: bob,
          identityVerifier: verifier,
        ).decryptBytes(base64Decode(kCarolFirstPreKeyMessage), _carol),
        throwsA(isA<MissingKyberPreKeyException>()),
      );

      expect(verifier.requests, isEmpty);
      expect(await bob.getIdentity(_carol), pin);
      expect(await bob.loadSessionBytes(_carol), session);
      expect(await bob.containsPreKey(102), isTrue);
    });

    test('a new classical session of a known peer is refused and the old one stays', () async {
      final InMemoryProtocolStore bob = await _bobWithDave();
      final Uint8List session = (await bob.loadSessionBytes(_dave))!;

      await expectLater(
        SignalDecryptionService(protocolStore: bob).decryptBytes(base64Decode(kDaveNewClassicalPreKeyMessage), _dave),
        throwsA(isA<MissingKyberPreKeyException>()),
      );

      expect(await bob.loadSessionBytes(_dave), session);
      expect(await bob.containsPreKey(201), isTrue);
    });

    test('a further PreKey message of an established classical session still decrypts', () async {
      final InMemoryProtocolStore bob = await _bobWithDave();
      final DecryptionResult result = await SignalDecryptionService(
        protocolStore: bob,
      ).decryptBytes(base64Decode(kDaveSecondPreKeyMessage), _dave);
      expect(utf8.decode(result.bytes), kDaveSecondPlaintext);
    });

    test('is classified as a desynchronised bundle, which the host heals', () async {
      expect(classifyDecryptFailure(MissingKyberPreKeyException(_carol)), DecryptFailureKind.bundleDesync);
    });
  });
}
