import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import '../support/fake_identity_verifier.dart';
import '../support/signal_test_peer.dart';

const SignalProtocolAddress _alice = SignalProtocolAddress('alice', 1);
const SignalProtocolAddress _bob = SignalProtocolAddress('bob', 1);
const int _preKeyId = 31337;
const int _signedPreKeyId = 22;
const PeerDeviceBinding _binding = PeerDeviceBinding(scheme: 'eip712_v1', payload: '{}', signature: '0x00');

InMemoryProtocolStore _newStore() =>
    InMemoryProtocolStore(identityKeyPair: generateIdentityKeyPair(), localAddressId: generateRegistrationId(false));

Future<PreKeyBundle> _bundleFor(SignalProtocolStore store) async {
  final IdentityKeyPair identity = await store.getIdentityKeyPair();
  final ECKeyPair preKey = Curve.generateKeyPair();
  final ECKeyPair signed = Curve.generateKeyPair();
  final Uint8List signature = Curve.calculateSignature(identity.getPrivateKey(), signed.publicKey.serialize());
  await store.storePreKey(_preKeyId, PreKeyRecord(_preKeyId, preKey));
  await store.storeSignedPreKey(
    _signedPreKeyId,
    SignedPreKeyRecord(_signedPreKeyId, Int64(DateTime.now().millisecondsSinceEpoch), signed, signature),
  );
  return withKyberPreKey(
    PreKeyBundle(
      await store.getLocalRegistrationId(),
      1,
      _preKeyId,
      preKey.publicKey,
      _signedPreKeyId,
      signed.publicKey,
      signature,
      identity.getPublicKey(),
    ),
    await publishKyberPreKey(store),
  );
}

Future<IdentityKey> _identityOf(SignalProtocolStore store) async => (await store.getIdentityKeyPair()).getPublicKey();

/// Bob's receiving side with a fresh PreKey message from Alice waiting.
Future<Uint8List> _messageFromAlice(InMemoryProtocolStore alice, SignalProtocolStore bob) async {
  await SignalSessionService(protocolStore: alice).buildSession(_bob, await _bundleFor(bob));
  return SignalEncryptionService(protocolStore: alice).encryptBytes(Uint8List.fromList(utf8.encode('hello')), _bob);
}

/// The SQLite store of [database], holding [source]'s local identity.
Future<SqliteProtocolStore> _sqliteStore(SignalKeyDatabase database, InMemoryProtocolStore source) async {
  final SqliteProtocolStore store = SqliteProtocolStore(dao: database.dao, localRegistrationId: await source.getLocalRegistrationId());
  await store.setLocalIdentityKeyPair(await source.getIdentityKeyPair());
  return store;
}

void main() {
  setUpAll(ensureSignalRustLoaded);

  late InMemoryProtocolStore alice;
  late InMemoryProtocolStore bob;
  late FakeIdentityVerifier verifier;

  setUp(() {
    alice = _newStore();
    bob = _newStore();
    verifier = FakeIdentityVerifier();
  });

  SignalSessionService outbound({bool judged = true}) =>
      SignalSessionService(protocolStore: alice, identityVerifier: judged ? verifier : null);

  group('outbound bundle', () {
    for (final bool changed in <bool>[false, true]) {
      for (final PeerIdentityDecision decision in PeerIdentityDecision.values) {
        test('${changed ? 'changed key' : 'first contact'} answered ${decision.name}', () async {
          final IdentityKey? pinned = changed ? generateIdentityKeyPair().getPublicKey() : null;
          if (pinned != null) await alice.saveIdentity(_bob, pinned);
          verifier.decision = decision;
          final PreKeyBundle bundle = await _bundleFor(bob);
          final Future<void> build = outbound().buildSession(_bob, bundle, binding: _binding);

          final bool admitted = decision == PeerIdentityDecision.accept || decision == PeerIdentityDecision.acceptUnverified;
          if (admitted) {
            await build;
            expect(await alice.containsSession(_bob), isTrue);
            expect(await alice.getIdentity(_bob), await _identityOf(bob));
          } else {
            await expectLater(
              build,
              throwsA(decision == PeerIdentityDecision.refuse ? isA<PeerIdentityRefusedException>() : isA<PeerIdentityDeferredException>()),
            );
            expect(await alice.containsSession(_bob), isFalse);
            expect(await alice.getIdentity(_bob), pinned);
          }

          final PeerIdentityRequest request = verifier.requests.single;
          expect(request.address, _bob);
          expect(request.identityKey, await _identityOf(bob));
          expect(request.binding, same(_binding));
          expect(request.source, PeerIdentitySource.outboundBundle);
          expect(request.isFirstContact, !changed);
          expect(request.replacesPinnedKey, changed);
          expect(verifier.replacements, hasLength(admitted && changed ? 1 : 0));
          if (admitted && changed) {
            expect(verifier.replacements.single.previousIdentityKey, pinned);
            expect(verifier.replacements.single.verified, decision == PeerIdentityDecision.accept);
          }
        });
      }
    }

    test('without a verifier a first contact is pinned and a changed key is refused', () async {
      await outbound(judged: false).buildSession(_bob, await _bundleFor(bob));
      expect(await alice.getIdentity(_bob), await _identityOf(bob));
      final Uint8List session = (await alice.loadSessionBytes(_bob))!;

      await expectLater(
        outbound(judged: false).buildSession(_bob, await _bundleFor(_newStore())),
        throwsA(isA<PeerIdentityRefusedException>()),
      );
      expect(await alice.getIdentity(_bob), await _identityOf(bob));
      expect(await alice.loadSessionBytes(_bob), session);
    });

    test('a path that forbids rotation is not asked about a changed key', () async {
      await alice.saveIdentity(_bob, generateIdentityKeyPair().getPublicKey());
      await expectLater(
        outbound().buildSession(_bob, await _bundleFor(bob), allowIdentityRotation: false),
        throwsA(allOf(isA<UntrustedIdentityException>(), isNot(isA<PeerIdentityException>()))),
      );
      expect(verifier.requests, isEmpty);
    });

    test('a verifier that throws defers', () async {
      verifier.onJudge = (PeerIdentityRequest _) async => throw const SocketException('offline');
      await expectLater(outbound().buildSession(_bob, await _bundleFor(bob)), throwsA(isA<PeerIdentityDeferredException>()));
      expect(await alice.getIdentity(_bob), isNull);
    });

    test('a pin that moves during judgement is asked about again', () async {
      final IdentityKey other = generateIdentityKeyPair().getPublicKey();
      verifier.onJudge = (PeerIdentityRequest request) async {
        // Same peer, while the question is open: no lock may be held.
        if (verifier.requests.length == 1) {
          await outbound(judged: false).removeIdentity(_bob);
          await alice.saveIdentity(_bob, other);
        }
      };
      await outbound().buildSession(_bob, await _bundleFor(bob));

      expect(verifier.requests, hasLength(2));
      expect(verifier.requests.last.pinnedIdentityKey, other);
      expect(await alice.getIdentity(_bob), await _identityOf(bob));
    });

    test('a pin that never settles defers', () async {
      verifier.onJudge = (PeerIdentityRequest _) async => alice.saveIdentity(_bob, generateIdentityKeyPair().getPublicKey());
      await expectLater(outbound().buildSession(_bob, await _bundleFor(bob)), throwsA(isA<PeerIdentityDeferredException>()));
      expect(await alice.containsSession(_bob), isFalse);
    });

    test('concurrent builds for one peer do not deadlock while the verifier is slow', () async {
      final Completer<void> answer = Completer<void>();
      verifier.onJudge = (PeerIdentityRequest _) => answer.future;
      final PreKeyBundle bundle = await _bundleFor(bob);
      final Future<void> first = outbound().buildSession(_bob, bundle);
      final Future<void> second = outbound().buildSession(_bob, bundle);
      // The peer lock is free while the verifier is being asked.
      await outbound(judged: false).deleteSession(_bob);
      answer.complete();
      await Future.wait(<Future<void>>[first, second]).timeout(const Duration(seconds: 10));
      expect(await alice.containsSession(_bob), isTrue);
    });
  });

  group('inbound PreKey message', () {
    late Uint8List message;

    setUp(() async => message = await _messageFromAlice(alice, bob));

    SignalDecryptionService inbound({bool judged = true, bool rotate = true, CryptoEventSink? events}) => SignalDecryptionService(
      protocolStore: bob,
      identityVerifier: judged ? verifier : null,
      allowIdentityRotation: rotate,
      eventSink: events,
    );

    for (final bool changed in <bool>[false, true]) {
      for (final PeerIdentityDecision decision in PeerIdentityDecision.values) {
        test('${changed ? 'changed key' : 'first contact'} answered ${decision.name}', () async {
          final IdentityKey? pinned = changed ? generateIdentityKeyPair().getPublicKey() : null;
          if (pinned != null) await bob.saveIdentity(_alice, pinned);
          verifier.decision = decision;
          final _Events events = _Events();
          final Future<DecryptionResult> decrypt = inbound(events: events).decryptBytes(message, _alice);

          final bool admitted = decision == PeerIdentityDecision.accept || decision == PeerIdentityDecision.acceptUnverified;
          if (admitted) {
            expect(utf8.decode((await decrypt).bytes), 'hello');
            expect(await bob.getIdentity(_alice), await _identityOf(alice));
            expect(await bob.containsPreKey(_preKeyId), isFalse);
          } else {
            await expectLater(
              decrypt,
              throwsA(decision == PeerIdentityDecision.refuse ? isA<PeerIdentityRefusedException>() : isA<PeerIdentityDeferredException>()),
            );
            expect(await bob.getIdentity(_alice), pinned);
            expect(await bob.containsSession(_alice), isFalse);
            expect(await bob.containsPreKey(_preKeyId), isTrue, reason: 'no one-time prekey is consumed');
            expect(
              events.values.whereType<PeerSecureChannelDecryptFailed>().map((PeerSecureChannelDecryptFailed e) => e.kind),
              decision == PeerIdentityDecision.refuse ? <DecryptFailureKind>[DecryptFailureKind.untrustedIdentity] : isEmpty,
            );
          }

          final PeerIdentityRequest request = verifier.requests.single;
          expect(request.source, PeerIdentitySource.inboundPreKeyMessage);
          expect(request.identityKey, await _identityOf(alice));
          expect(request.binding, isNull);
          expect(request.replacesPinnedKey, changed);
          expect(verifier.replacements, hasLength(admitted && changed ? 1 : 0));
        });
      }
    }

    test('a deferred message decrypts on a later try', () async {
      verifier.decision = PeerIdentityDecision.defer;
      await expectLater(inbound().decryptBytes(message, _alice), throwsA(isA<PeerIdentityDeferredException>()));
      verifier.decision = PeerIdentityDecision.accept;
      expect(utf8.decode((await inbound().decryptBytes(message, _alice)).bytes), 'hello');
    });

    test('without a verifier a first contact decrypts and a changed key is refused', () async {
      await bob.saveIdentity(_alice, generateIdentityKeyPair().getPublicKey());
      await expectLater(inbound(judged: false).decryptBytes(message, _alice), throwsA(isA<PeerIdentityRefusedException>()));
      expect(await bob.containsPreKey(_preKeyId), isTrue);
      await bob.removeIdentity(_alice);
      expect(utf8.decode((await inbound(judged: false).decryptBytes(message, _alice)).bytes), 'hello');
    });

    test('a preview never replaces a pin and is not asked about a changed key', () async {
      final IdentityKey pinned = generateIdentityKeyPair().getPublicKey();
      await bob.saveIdentity(_alice, pinned);
      await expectLater(
        inbound(rotate: false).decryptBytes(message, _alice),
        throwsA(allOf(isA<UntrustedIdentityException>(), isNot(isA<PeerIdentityException>()))),
      );
      expect(verifier.requests, isEmpty);
      expect(await bob.getIdentity(_alice), pinned);
    });

    test('a whisper on an established session is not judged', () async {
      await inbound().decryptBytes(message, _alice);
      final Uint8List reply = await SignalEncryptionService(protocolStore: bob).encryptBytes(Uint8List.fromList(<int>[1]), _alice);
      final FakeIdentityVerifier aliceVerifier = FakeIdentityVerifier(PeerIdentityDecision.refuse);
      await SignalDecryptionService(protocolStore: alice, identityVerifier: aliceVerifier).decryptBytes(reply, _bob);
      expect(aliceVerifier.requests, isEmpty);
    });

    test('processPreKeyMessage is judged too', () async {
      verifier.decision = PeerIdentityDecision.refuse;
      final SignalSessionService service = SignalSessionService(protocolStore: bob, identityVerifier: verifier);
      await expectLater(service.processPreKeyMessage(_alice, message), throwsA(isA<PeerIdentityRefusedException>()));
      expect(await bob.containsSession(_alice), isFalse);
      verifier.decision = PeerIdentityDecision.accept;
      await service.processPreKeyMessage(_alice, message);
      expect(await bob.containsSession(_alice), isTrue);
    });
  });

  group('native store with its decision store', () {
    late Directory directory;
    late SignalKeyDatabase database;
    late SqliteProtocolStore store;
    late IdentityKey pinned;
    late PreKeyBundle bundle;

    setUp(() async {
      directory = await Directory.systemTemp.createTemp('peer-identity-');
      database = await SignalKeyDatabase.open('${directory.path}/keys.db');
      store = await _sqliteStore(database, alice);
      pinned = generateIdentityKeyPair().getPublicKey();
      await store.saveIdentity(_bob, pinned);
      await store.storeSessionBytes(_bob, Uint8List.fromList(<int>[1, 2, 3]));
      bundle = await _bundleFor(bob);
    });

    tearDown(() async {
      await database.close();
      await directory.delete(recursive: true);
    });

    SignalSessionService service() =>
        SignalSessionService(protocolStore: store, identityVerifier: verifier, identityChanges: database.identityChanges);

    test('an accepted change goes through the decision store', () async {
      await service().buildSession(_bob, bundle);
      expect(await store.getIdentity(_bob), await _identityOf(bob));
      expect(await database.identityChanges.get(_bob.getName()), isNull);
      expect(verifier.replacements.single.identityKey, await _identityOf(bob));
    });

    test('a refusal leaves the pin and the session', () async {
      verifier.decision = PeerIdentityDecision.refuse;
      await expectLater(service().buildSession(_bob, bundle), throwsA(isA<PeerIdentityRefusedException>()));
      expect(await store.getIdentity(_bob), pinned);
      expect(await store.loadSessionBytes(_bob), <int>[1, 2, 3]);
    });

    test('a stored rejection outlives an accept', () async {
      final IdentityChange change = (await database.identityChanges.observe(_bob.getName(), bundle.getIdentityKey()))!;
      await database.identityChanges.reject(change);
      await expectLater(service().buildSession(_bob, bundle), throwsA(isA<PeerIdentityRefusedException>()));
      expect(await store.getIdentity(_bob), pinned);
      expect(verifier.replacements, isEmpty);
    });

    test('a verifier may use the decision store while it judges', () async {
      verifier.onJudge = (PeerIdentityRequest request) => database.identityChanges.observe(request.address.getName(), request.identityKey);
      await service().buildSession(_bob, bundle).timeout(const Duration(seconds: 10));
      expect(await store.getIdentity(_bob), await _identityOf(bob));
    });
  });

  group('prepared receive', () {
    test('is judged before the preparation scope and keeps the first contact out when deferred', () async {
      final Uint8List message = await _messageFromAlice(alice, bob);
      final SignalDecryptionService service = SignalDecryptionService(protocolStore: bob, identityVerifier: verifier);
      Future<void> receive() =>
          service.prepareReceive(message, _alice, boundary: _Boundary(), normalizeAndSeal: (DecryptionResult result) => result.bytes);

      verifier.decision = PeerIdentityDecision.defer;
      await expectLater(receive(), throwsA(isA<PeerIdentityDeferredException>()));
      expect(await bob.getIdentity(_alice), isNull);
      verifier.decision = PeerIdentityDecision.accept;
      await receive();
      expect(await bob.getIdentity(_alice), await _identityOf(alice));
    });
  });

  test('SessionCipher peers still interoperate after a judged build', () async {
    await outbound().buildSession(_bob, await _bundleFor(bob));
    final CiphertextMessage first = await SessionCipher(alice, null, null, null, _bob).encrypt(Uint8List.fromList(<int>[5]));
    expect(await SessionCipher(bob, null, null, null, _alice).decrypt(first as PreKeySignalMessage), <int>[5]);
  });
}

class _Events implements CryptoEventSink {
  final List<CryptoEvent> values = <CryptoEvent>[];

  @override
  void add(CryptoEvent event) => values.add(event);
}

final class _Boundary implements SignalReceivePreparationBoundary {
  @override
  void checkCanStart() {}

  @override
  Future<void> persist(Future<Uint8List> Function() prepareSealed, {required void Function() checkCurrent}) async {
    await prepareSealed();
    checkCurrent();
  }
}
