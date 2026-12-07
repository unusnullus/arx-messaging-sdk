import 'dart:convert';
import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';
import '../support/signal_test_peer.dart';

void main() {
  setUpAll(ensureSignalRustLoaded);
  const SignalProtocolAddress bobAddress = SignalProtocolAddress('bob', kSignalDeviceId);

  late InMemoryProtocolStore aliceStore;
  late InMemoryProtocolStore bobStore;
  late SignalSessionService aliceSessionService;
  late PreKeyBundle bobPreKeyBundle;

  setUp(() async {
    final IdentityKeyPair aliceIdentity = generateIdentityKeyPair();
    final IdentityKeyPair bobIdentity = generateIdentityKeyPair();

    aliceStore = InMemoryProtocolStore(identityKeyPair: aliceIdentity, localAddressId: generateRegistrationId(false));
    bobStore = InMemoryProtocolStore(identityKeyPair: bobIdentity, localAddressId: generateRegistrationId(false));
    aliceSessionService = SignalSessionService(protocolStore: aliceStore);

    final ECKeyPair bobPreKeyPair = Curve.generateKeyPair();
    final ECKeyPair bobSignedPreKeyPair = Curve.generateKeyPair();
    final Uint8List bobSignedPreKeySignature = Curve.calculateSignature(
      bobIdentity.getPrivateKey(),
      bobSignedPreKeyPair.publicKey.serialize(),
    );

    const int bobPreKeyId = 31337;
    const int bobSignedPreKeyId = 22;

    bobPreKeyBundle = PreKeyBundle(
      await bobStore.getLocalRegistrationId(),
      kSignalDeviceId,
      bobPreKeyId,
      bobPreKeyPair.publicKey,
      bobSignedPreKeyId,
      bobSignedPreKeyPair.publicKey,
      bobSignedPreKeySignature,
      bobIdentity.getPublicKey(),
    );

    await bobStore.storePreKey(bobPreKeyId, PreKeyRecord(bobPreKeyId, bobPreKeyPair));
    await bobStore.storeSignedPreKey(
      bobSignedPreKeyId,
      SignedPreKeyRecord(bobSignedPreKeyId, Int64(DateTime.now().millisecondsSinceEpoch), bobSignedPreKeyPair, bobSignedPreKeySignature),
    );
  });

  group('SignalSessionService', () {
    test('buildSession from pre-key bundle succeeds', () async {
      await aliceSessionService.buildSession(bobAddress, bobPreKeyBundle);

      final bool exists = await aliceStore.containsSession(bobAddress);
      expect(exists, isTrue);
    });

    test('hasSession returns true after build', () async {
      await aliceSessionService.buildSession(bobAddress, bobPreKeyBundle);

      final bool result = await aliceSessionService.hasSession(bobAddress);
      expect(result, isTrue);
    });

    test('hasSession returns false before build', () async {
      final bool result = await aliceSessionService.hasSession(bobAddress);
      expect(result, isFalse);
    });

    test('deleteSession removes it', () async {
      await aliceSessionService.buildSession(bobAddress, bobPreKeyBundle);
      expect(await aliceSessionService.hasSession(bobAddress), isTrue);

      await aliceSessionService.deleteSession(bobAddress);
      expect(await aliceSessionService.hasSession(bobAddress), isFalse);
    });

    test('deleteAllSessions clears store', () async {
      await aliceSessionService.buildSession(bobAddress, bobPreKeyBundle);
      expect(await aliceSessionService.hasSession(bobAddress), isTrue);

      await aliceSessionService.deleteAllSessions(bobAddress.getName());
      expect(await aliceSessionService.hasSession(bobAddress), isFalse);
    });

    test('buildSession with invalid bundle throws', () async {
      final IdentityKeyPair fakeIdentity = generateIdentityKeyPair();

      // Bundle with a signed pre-key signature that doesn't match the identity key
      final ECKeyPair fakeSignedPreKeyPair = Curve.generateKeyPair();
      final Uint8List wrongSignature = Curve.calculateSignature(fakeIdentity.getPrivateKey(), fakeSignedPreKeyPair.publicKey.serialize());

      final PreKeyBundle invalidBundle = PreKeyBundle(
        42,
        kSignalDeviceId,
        1,
        Curve.generateKeyPair().publicKey,
        2,
        fakeSignedPreKeyPair.publicKey,
        wrongSignature,
        // Use Bob's identity key but the signature was made with fakeIdentity
        (await bobStore.getIdentityKeyPair()).getPublicKey(),
      );

      await expectLater(aliceSessionService.buildSession(bobAddress, invalidBundle), throwsA(isA<InvalidKeyException>()));
    });

    test('removeIdentity drops a stale identity so the address becomes TOFU again', () async {
      final IdentityKey staleKey = generateIdentityKeyPair().getPublicKey();
      final IdentityKey freshKey = generateIdentityKeyPair().getPublicKey();
      await aliceStore.saveIdentity(bobAddress, staleKey);
      expect(await aliceStore.isTrustedIdentity(bobAddress, freshKey, Direction.receiving), isFalse);

      await aliceSessionService.removeIdentity(bobAddress);

      expect(await aliceStore.getIdentity(bobAddress), isNull);
      expect(await aliceStore.isTrustedIdentity(bobAddress, freshKey, Direction.receiving), isTrue);
    });

    // PRD-SC-01 §C2 — when the first `processPreKeyBundle` fails with
    // UntrustedIdentityException and the retry also fails (here: due to a
    // bundle whose signed-pre-key signature does NOT verify against the
    // bundle's identity key), the second exception must propagate.
    test('buildSession rethrows when retry after identity rotation also fails (e.g. invalid signed pre-key signature)', () async {
      // Pre-seed aliceStore with a STALE identity for Bob so the first
      // trust check fails → UntrustedIdentityException is thrown.
      final IdentityKeyPair staleBobIdentity = generateIdentityKeyPair();
      await aliceStore.saveIdentity(bobAddress, staleBobIdentity.getPublicKey());

      // Corrupt bundle: identity = Bob's REAL identity, but the signed
      // pre-key signature was generated with a DIFFERENT identity. Bundle
      // is internally inconsistent.
      final IdentityKeyPair bobIdentity = await bobStore.getIdentityKeyPair();
      final IdentityKeyPair otherIdentity = generateIdentityKeyPair();
      final ECKeyPair otherSignedPreKeyPair = Curve.generateKeyPair();
      final Uint8List wrongSignature = Curve.calculateSignature(
        otherIdentity.getPrivateKey(), // wrong signing key
        otherSignedPreKeyPair.publicKey.serialize(),
      );

      final PreKeyBundle inconsistentBundle = PreKeyBundle(
        await bobStore.getLocalRegistrationId(),
        kSignalDeviceId,
        1,
        Curve.generateKeyPair().publicKey,
        2,
        otherSignedPreKeyPair.publicKey,
        wrongSignature,
        bobIdentity.getPublicKey(), // identity says Bob, signature says other
      );

      // First processPreKeyBundle: trust check fails (stale identity vs
      // bundle.identity) → UntrustedIdentityException.
      // Retry after saving Bob's identity: trust passes, but signature
      // check throws InvalidKeyException — buildSession rethrows that.
      await expectLater(aliceSessionService.buildSession(bobAddress, inconsistentBundle), throwsA(isA<InvalidKeyException>()));

      // Side effect: the rotated identity was persisted before the retry.
      final IdentityKey? stored = await aliceStore.getIdentity(bobAddress);
      expect(stored, isNotNull);
      expect(stored!.serialize(), equals(bobIdentity.getPublicKey().serialize()), reason: 'identity was rotated before the failing retry');
    });

    // AM-1720 Phase 1a — this covers the DEFAULT `allowIdentityRotation: true`
    // path, i.e. the authenticated callers (`ensureSession`,
    // `ensureSessionWithBundle`). Their behaviour is deliberately unchanged: a
    // changed peer identity is still auto-accepted so a legitimate reinstall /
    // account restore recovers. Only the unauthenticated heal path opts out —
    // see the `allowIdentityRotation: false` test below.
    test('buildSession handles UntrustedIdentityException by saving identity and retrying (allowIdentityRotation: true)', () async {
      // First, save a different identity for Bob so Alice's store considers
      // Bob's real key untrusted on the first attempt.
      final IdentityKeyPair differentIdentity = generateIdentityKeyPair();
      await aliceStore.saveIdentity(bobAddress, differentIdentity.getPublicKey());

      // Mark Bob's address as "not trusted" for sending by overriding isTrustedIdentity
      // Since InMemoryIdentityKeyStore returns false when the stored key differs,
      // buildSession should catch UntrustedIdentityException, save the new key, and retry.
      await aliceSessionService.buildSession(bobAddress, bobPreKeyBundle);

      expect(await aliceSessionService.hasSession(bobAddress), isTrue);

      // Verify the session actually works by encrypting a message
      final SessionCipher cipher = SessionCipher(aliceStore, aliceStore, aliceStore, aliceStore, bobAddress);
      final CiphertextMessage encrypted = await cipher.encrypt(Uint8List.fromList(utf8.encode('test')));
      expect(encrypted.serialize(), isNotEmpty);
    });

    // AM-1720 Phase 1a — identity-rotation policy. `buildSession` used to
    // catch `UntrustedIdentityException`, `saveIdentity(newKey)` and retry
    // UNCONDITIONALLY, which silently overwrote a pinned identity even on the
    // unauthenticated heal path (`InternalSessionManager.rebuildSession`) that
    // documents the exact opposite guarantee.
    group('AM-1720 identity-rotation policy', () {
      test('allowIdentityRotation: false rethrows UntrustedIdentityException and never calls saveIdentity', () async {
        final _SaveIdentitySpyStore spyStore = _SaveIdentitySpyStore(
          identityKeyPair: generateIdentityKeyPair(),
          localAddressId: generateRegistrationId(false),
        );
        final SignalSessionService service = SignalSessionService(protocolStore: spyStore);

        // Pin an identity for Bob that differs from the one his bundle carries —
        // the "peer re-registered, or an attacker swapped the bundle" case.
        final IdentityKey pinned = generateIdentityKeyPair().getPublicKey();
        await spyStore.saveIdentity(bobAddress, pinned);
        final int savesAfterPin = spyStore.saveIdentityCalls;

        await expectLater(
          service.buildSession(bobAddress, bobPreKeyBundle, allowIdentityRotation: false),
          throwsA(isA<UntrustedIdentityException>()),
        );

        expect(spyStore.saveIdentityCalls, equals(savesAfterPin), reason: 'no identity write on the unauthenticated path');

        final IdentityKey? stored = await spyStore.getIdentity(bobAddress);
        expect(stored, isNotNull);
        expect(stored!.serialize(), equals(pinned.serialize()), reason: 'the pinned identity survives the failed build');
        expect(await service.hasSession(bobAddress), isFalse, reason: 'no session built from an untrusted bundle');

        // The pin is still enforced afterwards: the bundle identity is rejected.
        final IdentityKey bundleIdentity = (await bobStore.getIdentityKeyPair()).getPublicKey();
        expect(await spyStore.isTrustedIdentity(bobAddress, bundleIdentity, Direction.receiving), isFalse);
      });

      test('default (allowIdentityRotation: true) still rotates and builds — authenticated path regression guard', () async {
        final _SaveIdentitySpyStore spyStore = _SaveIdentitySpyStore(
          identityKeyPair: generateIdentityKeyPair(),
          localAddressId: generateRegistrationId(false),
        );
        final SignalSessionService service = SignalSessionService(protocolStore: spyStore);

        final IdentityKey stale = generateIdentityKeyPair().getPublicKey();
        await spyStore.saveIdentity(bobAddress, stale);
        final int savesAfterPin = spyStore.saveIdentityCalls;

        await service.buildSession(bobAddress, bobPreKeyBundle);

        expect(spyStore.saveIdentityCalls, greaterThan(savesAfterPin), reason: 'the rotation path writes the new identity');
        expect(await service.hasSession(bobAddress), isTrue);

        final IdentityKey bundleIdentity = (await bobStore.getIdentityKeyPair()).getPublicKey();
        final IdentityKey? stored = await spyStore.getIdentity(bobAddress);
        expect(stored!.serialize(), equals(bundleIdentity.serialize()), reason: 'identity rotated to the bundle key');
      });

      test('allowIdentityRotation: false is a no-op when the identity matches — a normal build still succeeds', () async {
        // The flag must only gate the ROTATION branch; an untouched/matching
        // identity must keep building normally, otherwise the heal path would
        // regress for the common ratchet-desync case it exists to fix.
        final IdentityKey bundleIdentity = (await bobStore.getIdentityKeyPair()).getPublicKey();
        await aliceStore.saveIdentity(bobAddress, bundleIdentity);

        await aliceSessionService.buildSession(bobAddress, bobPreKeyBundle, allowIdentityRotation: false);

        expect(await aliceSessionService.hasSession(bobAddress), isTrue);
      });
    });

    // PRD-SC-01 §A3 — `processPreKeyMessage` is part of the public API and
    // must keep its current contract (process inbound PreKey message →
    // session + identity persisted). Tracking it here pins the behaviour
    // until/unless the deletion follow-up PRD removes the method.
    group('processPreKeyMessage', () {
      // Alice's address from Bob's POV — Bob is the receiver in the success
      // test; the message travels Alice → Bob, so on Bob's side the sender
      // is `aliceAddress`.
      const SignalProtocolAddress aliceAddress = SignalProtocolAddress('alice', kSignalDeviceId);

      test('processes a real PreKey message, establishes the session, and stores sender identity', () async {
        // Bob's session service is what actually consumes the inbound message
        // — it owns `bobStore` (the receiver's store). Alice plays the
        // sender role using bobPreKeyBundle from the outer setUp.
        final SignalSessionService bobSessionService = SignalSessionService(protocolStore: bobStore);

        // Alice builds a session to Bob (using Bob's pre-key bundle) and
        // produces a PreKeySignalMessage.
        final SessionBuilder aliceToBobBuilder = SessionBuilder(aliceStore, aliceStore, aliceStore, aliceStore, bobAddress);
        await aliceToBobBuilder.processPreKeyBundle(bobPreKeyBundle);

        final SessionCipher aliceToBobCipher = SessionCipher(aliceStore, aliceStore, aliceStore, aliceStore, bobAddress);
        final CiphertextMessage encrypted = await aliceToBobCipher.encrypt(Uint8List.fromList(utf8.encode('hello bob')));
        expect(encrypted.getType(), equals(CiphertextMessage.prekeyType));
        final PreKeySignalMessage incoming = PreKeySignalMessage(encrypted.serialize());

        // Bob's session service consumes the inbound PreKey message.
        expect(await bobStore.containsSession(aliceAddress), isFalse, reason: 'no session before processPreKeyMessage');
        await bobSessionService.processPreKeyMessage(aliceAddress, incoming.serialize());

        expect(await bobStore.containsSession(aliceAddress), isTrue);
        // libsignal stores Alice's identity on Bob's side as part of the X3DH handshake.
        final IdentityKey? storedSenderIdentity = await bobStore.getIdentity(aliceAddress);
        expect(storedSenderIdentity, isNotNull);
        expect(storedSenderIdentity!.serialize(), equals((await aliceStore.getIdentityKeyPair()).getPublicKey().serialize()));
      });

      test('rethrows UntrustedIdentityException when the receiver already has a different identity for the sender', () async {
        // Pre-seed Bob's store with a STALE identity for Alice's address (as
        // if a previous incarnation of Alice was registered). The trust
        // check inside `SessionBuilder.process()` runs BEFORE the
        // session-state setup, so the failure surfaces synchronously and
        // is propagated without leaking an unhandled inner future (the
        // signed-pre-key path triggers a known libsignal Future-unwrapping
        // race that confuses the test runner — see Risk 4 in PRD-SC-01).
        final SignalSessionService bobSessionService = SignalSessionService(protocolStore: bobStore);

        final IdentityKey staleAliceIdentity = generateIdentityKeyPair().getPublicKey();
        await bobStore.saveIdentity(aliceAddress, staleAliceIdentity);

        // Alice → Bob PreKey message with Alice's REAL (different) identity.
        final SessionBuilder aliceToBobBuilder = SessionBuilder(aliceStore, aliceStore, aliceStore, aliceStore, bobAddress);
        await aliceToBobBuilder.processPreKeyBundle(bobPreKeyBundle);
        final SessionCipher aliceToBobCipher = SessionCipher(aliceStore, aliceStore, aliceStore, aliceStore, bobAddress);
        final CiphertextMessage encrypted = await aliceToBobCipher.encrypt(Uint8List.fromList(utf8.encode('hello bob')));
        final PreKeySignalMessage message = PreKeySignalMessage(encrypted.serialize());

        await expectLater(bobSessionService.processPreKeyMessage(aliceAddress, message.serialize()), throwsA(isA<UntrustedIdentityException>()));
      });
    });
  });
}

/// Counts [saveIdentity] calls so a test can prove the unauthenticated
/// `buildSession` path performs NO identity write at all (asserting on the
/// stored value alone would also pass if the code saved the same key back).
class _SaveIdentitySpyStore extends InMemoryProtocolStore {
  _SaveIdentitySpyStore({required super.identityKeyPair, required super.localAddressId});

  int saveIdentityCalls = 0;

  @override
  Future<bool> saveIdentity(SignalProtocolAddress address, IdentityKey? identityKey) {
    saveIdentityCalls++;
    return super.saveIdentity(address, identityKey);
  }
}
