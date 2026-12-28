// AM-5443 — what a sign-in over an existing key store does to the keys before
// it, and to messages that were already on their way to them.
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_messaging.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

const SignalProtocolAddress _alice = SignalProtocolAddress('alice', kSignalDeviceId);
const SignalProtocolAddress _bob = SignalProtocolAddress('bob', kSignalDeviceId);

class _Device {
  _Device(this.store, this.keys);

  final SqliteProtocolStore store;
  final SignalCryptoKeyManager keys;

  static Future<_Device> create() async {
    final SignalKeyDatabase db = await openTestDatabase();
    addTearDown(db.close);
    final SqliteProtocolStore store = SqliteProtocolStore(dao: db.dao, localRegistrationId: 7);
    return _Device(store, SignalCryptoKeyManager(keyGenerator: SignalKeyGenerator(), protocolStore: store));
  }

  Future<RegistrationKeyPayload> signIn() async {
    final RegistrationKeyPayload keys = await this.keys.generateRegistrationKeys();
    await this.keys.commitRegistrationKeys(keys, 'self');
    return keys;
  }

  Future<SignedPreKeyRotationPayload> rotate() async {
    final SignedPreKeyRotationPayload rotation = await keys.generateSignedPreKeyRotation();
    await keys.commitSignedPreKeyRotation(rotation);
    return rotation;
  }

  Future<Uint8List> send(String text) =>
      SignalEncryptionService(protocolStore: store).encryptBytes(Uint8List.fromList(utf8.encode(text)), _bob);

  Future<String> receive(Uint8List ciphertext) async =>
      utf8.decode((await SignalDecryptionService(protocolStore: store).decryptBytes(ciphertext, _alice)).bytes);
}

/// Alice starts a session with the keys the server hands out for Bob.
Future<void> _startSession(_Device alice, RegistrationKeyPayload bob, {SignedPreKeyRotationPayload? rotated, bool oneTimeKey = true}) {
  final KyberPreKeyEntry kyber = (rotated?.kyberLastResortPreKey ?? bob.kyberLastResortPreKey)!;
  return SignalSessionService(protocolStore: alice.store).buildSession(
    _bob,
    PreKeyBundleBuilder().buildFromRemoteData(
      peerId: 'bob',
      data: RemotePreKeyData(
        publicIdentityKey: bob.publicIdentityKey,
        publicSignedPreKey: rotated?.publicSignedPreKey ?? bob.publicSignedPreKey,
        signedPreKeySignature: rotated?.signedPreKeySignature ?? bob.signedPreKeySignature,
        signedPreKeyId: rotated?.signedPreKeyId ?? bob.signedPreKeyId,
        publicOneTimePreKey: oneTimeKey ? bob.oneTimePreKeys.first.publicKey : null,
        oneTimePreKeyId: oneTimeKey ? bob.oneTimePreKeys.first.id : null,
        kyberPreKeyId: kyber.id,
        publicKyberPreKey: kyber.publicKey,
        kyberPreKeySignature: kyber.signature,
      ),
    ),
  );
}

void main() {
  for (final bool rotatedBefore in <bool>[false, true]) {
    for (final bool oneTimeKey in <bool>[true, false]) {
      test('a first message to the keys before a sign-in is repaired, not read: '
          '${rotatedBefore ? 'rotated' : 'registered'} keys, ${oneTimeKey ? 'with' : 'without'} a one-time key', () async {
        final _Device alice = await _Device.create();
        final _Device bob = await _Device.create();
        await alice.signIn();
        final RegistrationKeyPayload before = await bob.signIn();
        final SignedPreKeyRotationPayload? rotated = rotatedBefore ? await bob.rotate() : null;
        await _startSession(alice, before, rotated: rotated, oneTimeKey: oneTimeKey);
        final Uint8List onItsWay = await alice.send('hello');

        await bob.signIn();

        Object? failure;
        try {
          await bob.receive(onItsWay);
        } on Object catch (error) {
          failure = error;
        }
        // The identity key it was encrypted to is gone. Both kinds are set aside at once and answered with a new session.
        printOnFailure('$failure');
        expect(classifyDecryptFailure(failure!), anyOf(DecryptFailureKind.bundleDesync, DecryptFailureKind.missingPreKey));
        expect(await bob.store.containsSession(_alice), isFalse);
      });
    }
  }

  test('a message of a session from before a sign-in is still read', () async {
    final _Device alice = await _Device.create();
    final _Device bob = await _Device.create();
    await alice.signIn();
    final RegistrationKeyPayload before = await bob.signIn();
    await _startSession(alice, before, rotated: await bob.rotate());
    expect(await bob.receive(await alice.send('one')), 'one');
    final Uint8List onItsWay = await alice.send('two');

    await bob.signIn();

    expect(await bob.receive(onItsWay), 'two');
  });

  test('a first message to the keys of a sign-in is read after the next rotation', () async {
    final _Device alice = await _Device.create();
    final _Device bob = await _Device.create();
    await alice.signIn();
    await bob.signIn();
    await bob.rotate();
    final RegistrationKeyPayload signIn = await bob.signIn();
    await _startSession(alice, signIn);
    final Uint8List onItsWay = await alice.send('hello');

    await bob.rotate();

    expect(await bob.receive(onItsWay), 'hello');
  });

  test('a sign-in that fails halfway leaves the keys before it, and can be repeated', () async {
    final SignalKeyDatabase db = await openTestDatabase();
    addTearDown(db.close);
    final _FailingStore store = _FailingStore(dao: db.dao, localRegistrationId: 7);
    final SignalCryptoKeyManager keys = SignalCryptoKeyManager(keyGenerator: SignalKeyGenerator(), protocolStore: store);
    await keys.commitRegistrationKeys(await keys.generateRegistrationKeys(), 'self');
    final SignedPreKeyRotationPayload rotation = await keys.generateSignedPreKeyRotation();
    await keys.commitSignedPreKeyRotation(rotation);
    final SignedPreKeyRotationPayload open = await keys.generateSignedPreKeyRotation();
    final Uint8List identity = (await store.getIdentityKeyPair()).serialize();

    final RegistrationKeyPayload signIn = await keys.generateRegistrationKeys();
    store.failing = true;
    await expectLater(keys.commitRegistrationKeys(signIn, 'self'), throwsStateError);
    expect((await store.getIdentityKeyPair()).serialize(), identity);
    expect(await store.loadSignedPreKeys(), hasLength(3));
    expect(await store.kyberLastResortPreKeyIds(), hasLength(3));
    expect((await keys.generateSignedPreKeyRotation()).publicSignedPreKey, open.publicSignedPreKey);

    store.failing = false;
    await keys.commitRegistrationKeys(signIn, 'self');
    expect(base64Encode((await store.getIdentityKeyPair()).getPublicKey().serialize()), signIn.publicIdentityKey);
    expect(await store.loadSignedPreKeys(), hasLength(1));
    expect(await store.kyberLastResortPreKeyIds(), <int>[signIn.kyberLastResortPreKey!.id]);
    expect(await keys.hasPendingSignedPreKeyRotation(), isFalse);
  });

  test('a first message to a rotation whose answer was lost is read after a restart', () async {
    final Directory directory = await Directory.systemTemp.createTemp('sign_in_keys');
    addTearDown(() => directory.delete(recursive: true));
    Future<({SignalKeyDatabase db, _Device device})> open() async {
      final SignalKeyDatabase db = await SignalKeyDatabase.open('${directory.path}/keys.db');
      final SqliteProtocolStore store = SqliteProtocolStore(dao: db.dao, localRegistrationId: 7);
      return (db: db, device: _Device(store, SignalCryptoKeyManager(keyGenerator: SignalKeyGenerator(), protocolStore: store)));
    }

    final _Device alice = await _Device.create();
    await alice.signIn();
    final ({SignalKeyDatabase db, _Device device}) before = await open();
    final RegistrationKeyPayload signIn = await before.device.signIn();
    final SignedPreKeyRotationPayload lost = await before.device.keys.generateSignedPreKeyRotation();
    await before.db.close();

    // The server took it and hands it out.
    await _startSession(alice, signIn, rotated: lost);
    final Uint8List onItsWay = await alice.send('hello');

    final ({SignalKeyDatabase db, _Device device}) after = await open();
    addTearDown(after.db.close);
    final SignedPreKeyRotationPayload again = await after.device.rotate();
    expect(again.publicSignedPreKey, lost.publicSignedPreKey);
    expect(again.kyberLastResortPreKey!.toJson(), lost.kyberLastResortPreKey!.toJson());
    expect(await after.device.receive(onItsWay), 'hello');
  });
}

/// Refuses to clear the marker of an open rotation, the last thing a sign-in does.
class _FailingStore extends SqliteProtocolStore {
  _FailingStore({required super.dao, required super.localRegistrationId});

  bool failing = false;

  @override
  Future<void> storePendingKeyRotation(Uint8List? marker) {
    if (failing) throw StateError('disk full');
    return super.storePendingKeyRotation(marker);
  }
}
