// AM-1809 — PQXDH + SPQR between two devices on the Rust engine, through the
// same services and stores production uses. Where a Kyber key is missing no
// new session is started (AM-5076); established classical ones carry on.
import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_messaging.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';
import '../fixtures/dart_0_7_4_unanswered_session.dart';
import '../support/fake_identity_verifier.dart';

const SignalProtocolAddress _alice = SignalProtocolAddress('alice', kSignalDeviceId);
const SignalProtocolAddress _bob = SignalProtocolAddress('bob', kSignalDeviceId);

class _Device {
  _Device(this.store, this.registration, this.batch);

  final InMemoryProtocolStore store;
  final RegistrationKeyPayload? registration;
  final PreKeyBatchPayload? batch;
  int _served = 0;

  static Future<_Device> create({required bool kyber, bool withKyberOneTimeKeys = true}) async {
    final InMemoryProtocolStore store = InMemoryProtocolStore(
      identityKeyPair: await SignalKeyGenerator().generateIdentityKeyPair(),
      localAddressId: 1,
    );
    final SignalCryptoKeyManager keys = SignalCryptoKeyManager(
      keyGenerator: SignalKeyGenerator(),
      protocolStore: store,
      kyberEnabled: () => kyber,
    );
    final RegistrationKeyPayload registration = await keys.generateRegistrationKeys();
    await keys.commitRegistrationKeys(registration, 'self');
    PreKeyBatchPayload? batch;
    if (kyber && withKyberOneTimeKeys) {
      batch = await keys.generatePreKeyBatch(count: 3);
      await keys.commitPreKeyBatch(batch);
    }
    return _Device(store, registration, batch);
  }

  /// A bundle as the backend serves it: one one-time EC prekey per fetch, and
  /// a one-time Kyber prekey while any is left, then the last-resort key.
  RemotePreKeyData nextBundle() {
    final int i = _served++;
    final RegistrationKeyPayload registration = this.registration!;
    final PreKeyBatchPayload? batch = this.batch;
    final KyberPreKeyEntry? kyber = batch != null && i < batch.kyberPreKeys.length
        ? batch.kyberPreKeys[i]
        : registration.kyberLastResortPreKey;
    return RemotePreKeyData(
      publicIdentityKey: registration.publicIdentityKey,
      publicSignedPreKey: registration.publicSignedPreKey,
      signedPreKeySignature: registration.signedPreKeySignature,
      signedPreKeyId: registration.signedPreKeyId,
      publicOneTimePreKey: registration.oneTimePreKeys[i].publicKey,
      oneTimePreKeyId: registration.oneTimePreKeys[i].id,
      kyberPreKeyId: kyber?.id,
      publicKyberPreKey: kyber?.publicKey,
      kyberPreKeySignature: kyber?.signature,
    );
  }

  SignalSessionService get sessions => SignalSessionService(protocolStore: store);

  Future<Uint8List> send(SignalProtocolAddress to, String text) =>
      SignalEncryptionService(protocolStore: store).encryptBytes(Uint8List.fromList(utf8.encode(text)), to);

  Future<String> receive(SignalProtocolAddress from, Uint8List ciphertext) async =>
      utf8.decode((await SignalDecryptionService(protocolStore: store).decryptBytes(ciphertext, from)).bytes);
}

Future<void> _converse(_Device alice, _Device bob) async {
  expect(await bob.receive(_alice, await alice.send(_bob, 'one')), 'one');
  expect(await alice.receive(_bob, await bob.send(_alice, 'two')), 'two');
  expect(await bob.receive(_alice, await alice.send(_bob, 'three')), 'three');
  expect(await alice.receive(_bob, await bob.send(_alice, 'four')), 'four');
}

void main() {
  setUpAll(ensureSignalRustLoaded);
  test('two Kyber-capable devices negotiate PQXDH + SPQR and consume the one-time Kyber prekey', () async {
    final _Device alice = await _Device.create(kyber: true);
    final _Device bob = await _Device.create(kyber: true);
    expect(await bob.store.countKyberPreKeys(), 3);

    await alice.sessions.buildSession(_bob, PreKeyBundleBuilder().buildFromRemoteData(peerId: 'bob', data: bob.nextBundle()));
    await _converse(alice, bob);

    for (final _Device device in <_Device>[alice, bob]) {
      final SignalSessionInfo info = (await device.sessions.sessionInfo(device == alice ? _bob : _alice))!;
      expect(info.sessionVersion, 4);
      expect(info.hasPqRatchet, isTrue);
      expect(info.canEncrypt, isTrue);
    }
    expect(await bob.store.countKyberPreKeys(), 2, reason: 'the one-time Kyber prekey is consumed with the session it started');
  });

  test('the last-resort Kyber prekey starts a PQXDH session and is not consumed', () async {
    final _Device alice = await _Device.create(kyber: true);
    final _Device bob = await _Device.create(kyber: true, withKyberOneTimeKeys: false);
    final List<int> lastResort = await bob.store.kyberLastResortPreKeyIds();
    expect(lastResort, hasLength(1));

    await alice.sessions.buildSession(_bob, PreKeyBundleBuilder().buildFromRemoteData(peerId: 'bob', data: bob.nextBundle()));
    await _converse(alice, bob);

    expect((await bob.sessions.sessionInfo(_alice))!.sessionVersion, 4);
    expect(await bob.store.kyberLastResortPreKeyIds(), lastResort);
    expect(await bob.store.loadKyberPreKey(lastResort.single), isNotNull);
  });

  test('a bundle without a Kyber prekey is refused and writes nothing', () async {
    final _Device alice = await _Device.create(kyber: true);
    final _Device bob = await _Device.create(kyber: false);
    expect(bob.registration!.kyberLastResortPreKey, isNull);
    final FakeIdentityVerifier verifier = FakeIdentityVerifier();

    await expectLater(
      SignalSessionService(
        protocolStore: alice.store,
        identityVerifier: verifier,
      ).buildSession(_bob, PreKeyBundleBuilder().buildFromRemoteData(peerId: 'bob', data: bob.nextBundle())),
      throwsA(isA<MissingKyberPreKeyException>()),
    );

    expect(await alice.store.containsSession(_bob), isFalse);
    expect(await alice.store.getIdentity(_bob), isNull);
    expect(verifier.requests, isEmpty);
  });

  test('a bundle without a Kyber prekey leaves an existing session and pin, whoever signed it', () async {
    final _Device alice = await _Device.create(kyber: true);
    final _Device bob = await _Device.create(kyber: true);
    await alice.sessions.buildSession(_bob, PreKeyBundleBuilder().buildFromRemoteData(peerId: 'bob', data: bob.nextBundle()));
    final Uint8List session = (await alice.store.loadSessionBytes(_bob))!;
    final IdentityKey pin = (await alice.store.getIdentity(_bob))!;
    final FakeIdentityVerifier verifier = FakeIdentityVerifier();
    final SignalSessionService service = SignalSessionService(protocolStore: alice.store, identityVerifier: verifier);

    for (final _Device peer in <_Device>[bob, await _Device.create(kyber: false)]) {
      final RemotePreKeyData data = peer.nextBundle();
      final RemotePreKeyData classical = RemotePreKeyData(
        publicIdentityKey: data.publicIdentityKey,
        publicSignedPreKey: data.publicSignedPreKey,
        signedPreKeySignature: data.signedPreKeySignature,
        signedPreKeyId: data.signedPreKeyId,
        publicOneTimePreKey: data.publicOneTimePreKey,
        oneTimePreKeyId: data.oneTimePreKeyId,
      );
      await expectLater(
        service.buildSession(_bob, PreKeyBundleBuilder().buildFromRemoteData(peerId: 'bob', data: classical)),
        throwsA(isA<MissingKyberPreKeyException>()),
      );
    }

    expect(verifier.requests, isEmpty);
    expect(await alice.store.loadSessionBytes(_bob), session);
    expect(await alice.store.getIdentity(_bob), pin);
  });

  test('the retired PQXDH switch changes nothing: a Kyber bundle always gives PQXDH', () async {
    final _Device alice = await _Device.create(kyber: true);
    final _Device bob = await _Device.create(kyber: true);
    final PreKeyBundleBuilder builder = PreKeyBundleBuilder(initiatePqxdh: () => false);

    await alice.sessions.buildSession(_bob, builder.buildFromRemoteData(peerId: 'bob', data: bob.nextBundle()));
    await _converse(alice, bob);
    expect((await alice.sessions.sessionInfo(_bob))!.sessionVersion, 4);
  });

  test('payloads that are neither message type are malformed, before any session is read', () async {
    final _Device bob = await _Device.create(kyber: true);
    final SignalDecryptionService service = SignalDecryptionService(protocolStore: bob.store);
    for (final List<int> junk in <List<int>>[
      <int>[],
      <int>[0x33],
      <int>[0x33, 0xff, 0xff, 0xff],
      List<int>.filled(64, 0),
    ]) {
      await expectLater(
        service.decryptBytes(Uint8List.fromList(junk), _alice),
        throwsA(isA<MalformedCiphertextException>()),
        reason: 'junk=$junk',
      );
    }
    expect(classifyDecryptFailure(const MalformedCiphertextException('x')), DecryptFailureKind.malformed);
  });

  test('a session Dart 0.7.4 started and the peer never answered is replaced, and still decrypts', () async {
    final InMemoryProtocolStore carol = _fixtureStore(kCarolIdentityKeyPair, kCarolRegistrationId);
    await carol.storeSession(_bobAddress, SessionRecord.fromSerialized(base64Decode(kCarolSessionWithBob)));
    // Bob read Carol's message and replied before the upgrade to v0.110.0.
    final InMemoryProtocolStore fixtureBob = _fixtureStore(kBobIdentityKeyPair, kBobRegistrationId);
    await fixtureBob.saveIdentity(_carolAddress, IdentityKey.fromBytes(base64Decode(kCarolIdentityAsPinnedByBob), 0));
    await fixtureBob.storeSessionBytes(_carolAddress, base64Decode(kBobSessionWithCarolV0741));
    final _Device alice = _Device(carol, null, null);
    final _Device bob = _Device(fixtureBob, null, null);

    // After the upgrade the stored session exists but cannot encrypt.
    expect(await alice.sessions.hasSession(_bobAddress), isTrue);
    expect(await alice.sessions.hasUsableSession(_bobAddress), isFalse);
    await expectLater(alice.send(_bobAddress, 'x'), throwsA(isA<NoSessionException>()));

    // Bob's reply on the old session still decrypts.
    expect(await alice.receive(_bobAddress, base64Decode(kBobReplyToCarolV0741)), kBobReplyPlaintext);
    // ...and that reply acknowledges the session, which makes it usable again.
    expect(await alice.sessions.hasUsableSession(_bobAddress), isTrue);
    expect(await bob.receive(_carolAddress, await alice.send(_bobAddress, 'after upgrade')), 'after upgrade');
  });

  test('ensureSession replaces an unanswered Dart-started session from a fresh bundle', () async {
    final InMemoryProtocolStore carol = _fixtureStore(kCarolIdentityKeyPair, kCarolRegistrationId);
    await carol.storeSession(_bobAddress, SessionRecord.fromSerialized(base64Decode(kCarolSessionWithBob)));
    final _Device alice = _Device(carol, null, null);
    final _Device bob = await _Device.create(kyber: true);
    expect(await alice.sessions.hasUsableSession(_bobAddress), isFalse);

    int fetches = 0;
    final SignalCodec codec = _codec(alice.store, () {
      fetches++;
      return bob.nextBundle();
    });
    await codec.encryptRawBytes(Uint8List.fromList(<int>[1]), recipientId: 'bob');
    expect(fetches, 1, reason: 'the unusable session was rebuilt from a fresh bundle');
    expect(await alice.sessions.hasUsableSession(_bobAddress), isTrue);

    await codec.encryptRawBytes(Uint8List.fromList(<int>[2]), recipientId: 'bob');
    expect(fetches, 1, reason: 'a usable session is not rebuilt');
  });
  test('a first message Dart 0.7.4 wrote and nobody read is refused and consumes no prekey', () async {
    final InMemoryProtocolStore bob = _fixtureStore(kBobIdentityKeyPair, kBobRegistrationId);
    await bob.storePreKey(102, PreKeyRecord.fromBuffer(base64Decode(kBobPreKey102)));
    await bob.storeSignedPreKey(1, SignedPreKeyRecord.fromSerialized(base64Decode(kBobSignedPreKey1)));

    await expectLater(
      _Device(bob, null, null).receive(_carolAddress, base64Decode(kCarolFirstPreKeyMessage)),
      throwsA(isA<MissingKyberPreKeyException>()),
    );

    expect(await bob.containsPreKey(102), isTrue);
    expect(await bob.containsSession(_carolAddress), isFalse);
    expect(await bob.getIdentity(_carolAddress), isNull);
  });

  test('ensureSession does not replace a classical session with another when the peer has no Kyber prekey', () async {
    final InMemoryProtocolStore carol = _fixtureStore(kCarolIdentityKeyPair, kCarolRegistrationId);
    await carol.storeSession(_bobAddress, SessionRecord.fromSerialized(base64Decode(kCarolSessionWithBob)));
    final Uint8List before = (await carol.loadSessionBytes(_bobAddress))!;
    final _Device bob = await _Device.create(kyber: false);

    await expectLater(
      _codec(carol, bob.nextBundle).encryptRawBytes(Uint8List.fromList(<int>[1]), recipientId: 'bob'),
      throwsA(isA<MissingKyberPreKeyException>()),
    );
    expect(await carol.loadSessionBytes(_bobAddress), before);
  });
}

const SignalProtocolAddress _bobAddress = SignalProtocolAddress('bob', kSignalDeviceId);
const SignalProtocolAddress _carolAddress = SignalProtocolAddress('carol', kSignalDeviceId);

InMemoryProtocolStore _fixtureStore(String identityKeyPair, int registrationId) =>
    InMemoryProtocolStore(identityKeyPair: IdentityKeyPair.fromSerialized(base64Decode(identityKeyPair)), localAddressId: registrationId);

class _Events implements CryptoEventSink {
  @override
  void add(CryptoEvent event) {}
}

class _Provider implements PreKeyProvider {
  _Provider(this._next);

  final RemotePreKeyData Function() _next;

  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async => _next();
}

SignalCodec _codec(SignalProtocolStore store, RemotePreKeyData Function() next) => SignalCodec(
  encryptionService: SignalEncryptionService(protocolStore: store),
  decryptionService: SignalDecryptionService(protocolStore: store),
  compressionService: CompressionService(),
  preKeyProvider: _Provider(next),
  encryptionPolicy: const EncryptionPolicy(plaintextEventTypes: <String>{}),
  eventSink: _Events(),
  sessionService: SignalSessionService(protocolStore: store),
);
