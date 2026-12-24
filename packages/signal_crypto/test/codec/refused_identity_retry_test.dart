// AM-5073 — every bundle fetch spends one of the peer's one-time prekeys, so a
// device whose identity key the host refused is not fetched for each message.
import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/src/codec/internal_session_manager.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import '../support/fake_identity_verifier.dart';

class _Peer implements PreKeyProvider {
  IdentityKeyPair identity = generateIdentityKeyPair();
  int fetches = 0;

  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    fetches++;
    final SignedPreKeyRecord signed = generateSignedPreKey(identity, 1);
    final PreKeyRecord oneTime = generatePreKeys(fetches, 1).single;
    final ({Uint8List record, SignalKyberPreKey public}) kyber = generateKyberPreKey(identity, 1);
    return RemotePreKeyData(
      publicIdentityKey: base64Encode(identity.getPublicKey().serialize()),
      publicSignedPreKey: base64Encode(signed.getKeyPair().publicKey.serialize()),
      signedPreKeySignature: base64Encode(signed.signature),
      signedPreKeyId: 1,
      publicOneTimePreKey: base64Encode(oneTime.getKeyPair().publicKey.serialize()),
      oneTimePreKeyId: oneTime.id,
      kyberPreKeyId: kyber.public.id,
      publicKyberPreKey: base64Encode(kyber.public.publicKey),
      kyberPreKeySignature: base64Encode(kyber.public.signature),
    );
  }
}

class _NoEvents implements CryptoEventSink {
  @override
  void add(CryptoEvent event) {}
}

void main() {
  setUpAll(ensureSignalRustLoaded);

  late InMemoryProtocolStore alice;
  late _Peer peer;
  late FakeIdentityVerifier verifier;
  late DateTime clock;
  late InternalSessionManager manager;

  InternalSessionManager managerOf({bool rememberRefusedIdentities = true}) => InternalSessionManager(
    sessionService: SignalSessionService(protocolStore: alice, identityVerifier: verifier),
    preKeyProvider: peer,
    bundleBuilder: PreKeyBundleBuilder(),
    addressParser: SignalAddressParser(),
    eventSink: _NoEvents(),
    rememberRefusedIdentities: rememberRefusedIdentities,
    now: () => clock,
  );

  setUp(() {
    alice = InMemoryProtocolStore(identityKeyPair: generateIdentityKeyPair(), localAddressId: generateRegistrationId(false));
    peer = _Peer();
    verifier = FakeIdentityVerifier(PeerIdentityDecision.refuse);
    clock = DateTime.utc(2026);
    manager = managerOf();
  });

  final Matcher refused = throwsA(isA<PeerIdentityRefusedException>());

  test('a refused device is fetched once until the interval has passed, then again', () async {
    for (int i = 0; i < 5; i++) {
      await expectLater(manager.ensureSession('bob'), refused);
    }
    await expectLater(manager.rebuildSession('bob'), refused);
    expect(peer.fetches, 1);

    clock = clock.add(InternalSessionManager.refusedIdentityRetryInterval);
    verifier.decision = PeerIdentityDecision.accept;
    await manager.ensureSession('bob');
    expect(peer.fetches, 2);
    expect(await alice.containsSession(const SignalProtocolAddress('bob', kSignalDeviceId)), isTrue);
  });

  test('another device of the same person is not affected', () async {
    await expectLater(manager.ensureSession('bob'), refused);
    verifier.decision = PeerIdentityDecision.accept;
    await manager.ensureSession('carol');
    expect(peer.fetches, 2);
  });

  test('a reset asks again at once', () async {
    await expectLater(manager.ensureSession('bob'), refused);
    await manager.resetPeerSession('bob');
    verifier.decision = PeerIdentityDecision.accept;
    await manager.ensureSession('bob');
    expect(peer.fetches, 2);
  });

  test('a host that remembers refusals itself decides when to ask again', () async {
    manager = managerOf(rememberRefusedIdentities: false);
    await expectLater(manager.ensureSession('bob'), refused);
    verifier.decision = PeerIdentityDecision.accept;
    await manager.ensureSession('bob');
    expect(peer.fetches, 2);
  });

  test('a deferred key is asked again at once', () async {
    verifier.decision = PeerIdentityDecision.defer;
    await expectLater(manager.ensureSession('bob'), throwsA(isA<PeerIdentityDeferredException>()));
    verifier.decision = PeerIdentityDecision.accept;
    await manager.ensureSession('bob');
    expect(peer.fetches, 2);
  });

  test('a repair that may not replace the pinned key does not block the next send', () async {
    verifier.decision = PeerIdentityDecision.accept;
    await manager.ensureSession('bob');
    peer.identity = generateIdentityKeyPair();
    await expectLater(manager.rebuildSession('bob'), throwsA(isA<SessionNotEstablished>()));
    await manager.deleteSession('bob');
    await manager.ensureSession('bob');
    expect(peer.fetches, 3);
  });
}
