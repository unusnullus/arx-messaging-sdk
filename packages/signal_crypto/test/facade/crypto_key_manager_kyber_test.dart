// AM-1809 — Kyber prekeys and signed-prekey rotation in the key manager, and
// the rollout switch that keeps every Kyber field out until it is on.
import 'dart:convert';

import 'package:fixnum/fixnum.dart';
import 'package:signal_crypto/signal_crypto_messaging.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

typedef _ManagerPair = ({InMemoryProtocolStore store, SignalCryptoKeyManager keys});

Future<_ManagerPair> _manager(bool Function() kyber) async {
  final InMemoryProtocolStore store = InMemoryProtocolStore(
    identityKeyPair: await SignalKeyGenerator().generateIdentityKeyPair(),
    localAddressId: 1,
  );
  return (store: store, keys: SignalCryptoKeyManager(keyGenerator: SignalKeyGenerator(), protocolStore: store, kyberEnabled: kyber));
}

/// Everything the server gets of a rotation.
Map<String, Object?> _fields(SignedPreKeyRotationPayload rotation) => <String, Object?>{
  'identity': rotation.publicIdentityKey,
  'signed': rotation.publicSignedPreKey,
  'signature': rotation.signedPreKeySignature,
  'id': rotation.signedPreKeyId,
  'kyber': rotation.kyberLastResortPreKey?.toJson(),
};

Future<List<int>> _signedIds(SignalProtocolStore store) async =>
    <int>[for (final SignedPreKeyRecord record in await store.loadSignedPreKeys()) record.id]..sort();

/// A failed rotation as versions before AM-5443 left it on a device without a Kyber key: a new pair beside the ones
/// of earlier attempts, and a marker that names only this one.
Future<void> _stageAsBefore(SignalProtocolStore store, {required int signedPreKeyId, required int kyberId}) async {
  final SignalKeyGenerator generator = SignalKeyGenerator();
  final IdentityKeyPair identity = await store.getIdentityKeyPair();
  await store.storeSignedPreKey(signedPreKeyId, await generator.generateSignedPreKey(identity, signedPreKeyId));
  await store.storeKyberPreKey(kyberId, (await generator.generateKyberPreKeys(identity, kyberId, 1)).single.record, lastResort: true);
  await store.storePendingKeyRotation(
    utf8.encode(jsonEncode(<String, int?>{'spk': signedPreKeyId, 'prev_spk': 1, 'kyber': kyberId, 'prev_kyber': null})),
  );
}

void main() {
  setUpAll(ensureSignalRustLoaded);
  test('switched off: no Kyber key is generated, uploaded or stored', () async {
    final _ManagerPair m = await _manager(() => false);
    final RegistrationKeyPayload registration = await m.keys.generateRegistrationKeys();
    expect(registration.kyberLastResortPreKey, isNull);
    await m.keys.commitRegistrationKeys(registration, 'self');
    expect(await m.keys.isKyberCapable(), isFalse);

    final PreKeyBatchPayload batch = await m.keys.generatePreKeyBatch(count: 5);
    expect(batch.preKeys, hasLength(5));
    expect(batch.kyberPreKeys, isEmpty);

    final SignedPreKeyRotationPayload rotation = await m.keys.generateSignedPreKeyRotation();
    expect(rotation.kyberLastResortPreKey, isNull);
  });

  test('registration keys carry a Kyber last-resort key in the wire format the backend checks', () async {
    final _ManagerPair m = await _manager(() => true);
    final RegistrationKeyPayload registration = await m.keys.generateRegistrationKeys();
    final KyberPreKeyEntry lastResort = registration.kyberLastResortPreKey!;

    expect(lastResort.publicKey, hasLength(2092));
    expect(lastResort.signature, hasLength(88));
    final List<int> key = base64Decode(lastResort.publicKey);
    expect(key, hasLength(1569));
    expect(key.first, 0x08, reason: 'Kyber1024, accepted by libsignal v0.74.1 through v0.106.2');
    expect(lastResort.toJson().keys, <String>['id', 'key', 'signature']);

    await m.keys.commitRegistrationKeys(registration, 'self');
    expect(await m.keys.isKyberCapable(), isTrue);
    expect(await m.store.kyberLastResortPreKeyIds(), <int>[lastResort.id]);
  });

  test('a Kyber-capable device refills both inventories with the same count and fresh ids', () async {
    final _ManagerPair m = await _manager(() => true);
    await m.keys.commitRegistrationKeys(await m.keys.generateRegistrationKeys(), 'self');

    // Two generates before either commit: ids must not overlap (AM-1261 shape).
    final PreKeyBatchPayload first = await m.keys.generatePreKeyBatch(count: 4);
    final PreKeyBatchPayload second = await m.keys.generatePreKeyBatch(count: 4);
    final Set<int> ids = <int>{
      for (final KyberPreKeyEntry k in first.kyberPreKeys) k.id,
      for (final KyberPreKeyEntry k in second.kyberPreKeys) k.id,
    };
    expect(first.kyberPreKeys, hasLength(4));
    expect(ids, hasLength(8));
    expect(ids, isNot(contains((await m.store.kyberLastResortPreKeyIds()).single)));

    await m.keys.commitPreKeyBatch(second);
    expect(await m.keys.kyberPreKeyCount(), 4);
    await m.keys.commitPreKeyBatch(first);
    expect(await m.keys.kyberPreKeyCount(), 8);
  });

  test('a device without a last-resort key uploads no one-time Kyber keys, even when switched on', () async {
    bool enabled = false;
    final _ManagerPair m = await _manager(() => enabled);
    await m.keys.commitRegistrationKeys(await m.keys.generateRegistrationKeys(), 'self');
    enabled = true;
    expect(
      (await m.keys.generatePreKeyBatch(count: 3)).kyberPreKeys,
      isEmpty,
      reason: 'the backend rejects them until a rotation adds a last-resort key',
    );
  });

  test('rotation: new keys are staged before the upload, and count only once committed', () async {
    bool enabled = false;
    final _ManagerPair m = await _manager(() => enabled);
    final RegistrationKeyPayload registration = await m.keys.generateRegistrationKeys();
    await m.keys.commitRegistrationKeys(registration, 'self');
    final int registeredAt = (await m.keys.currentSignedPreKeyTimestampMs())!;
    expect(registeredAt, closeTo(DateTime.now().millisecondsSinceEpoch, 60000));

    // First rotation after the switch turns on makes the device Kyber-capable.
    enabled = true;
    final SignedPreKeyRotationPayload first = await m.keys.generateSignedPreKeyRotation();
    expect(first.signedPreKeyId, registration.signedPreKeyId + 1);
    expect(first.publicIdentityKey, registration.publicIdentityKey);
    expect(first.publicSignedPreKey, isNot(registration.publicSignedPreKey));
    expect(first.kyberLastResortPreKey, isNotNull);

    // Staged: the private keys are already stored, so a server that accepted
    // the upload can be answered even if the commit never runs...
    expect(await m.store.containsSignedPreKey(first.signedPreKeyId), isTrue);
    expect(await m.store.loadKyberPreKey(first.kyberLastResortPreKey!.id), isNotNull);
    // ...but nothing treats them as accepted yet.
    expect(await m.keys.hasPendingSignedPreKeyRotation(), isTrue);
    expect(await m.keys.isKyberCapable(), isFalse);
    expect(await m.keys.currentSignedPreKeyTimestampMs(), registeredAt);
    expect((await m.keys.generatePreKeyBatch(count: 2)).kyberPreKeys, isEmpty);

    await m.keys.commitSignedPreKeyRotation(first);
    expect(await m.keys.hasPendingSignedPreKeyRotation(), isFalse);
    expect(await m.keys.isKyberCapable(), isTrue);
    expect(
      await m.store.containsSignedPreKey(registration.signedPreKeyId),
      isTrue,
      reason: 'bundles with the previous key may be in flight',
    );

    final SignedPreKeyRotationPayload second = await m.keys.generateSignedPreKeyRotation();
    await m.keys.commitSignedPreKeyRotation(second);
    expect(await m.store.containsSignedPreKey(registration.signedPreKeyId), isFalse);
    expect(await m.store.containsSignedPreKey(first.signedPreKeyId), isTrue);
    expect(await m.store.containsSignedPreKey(second.signedPreKeyId), isTrue);
    expect(await m.store.kyberLastResortPreKeyIds(), <int>[first.kyberLastResortPreKey!.id, second.kyberLastResortPreKey!.id]);

    await expectLater(m.keys.commitSignedPreKeyRotation(second), throwsStateError, reason: 'a rotation commits once');
  });

  test('rotation left pending: the next attempt hands out the same keys, and those of the server stay', () async {
    final _ManagerPair m = await _manager(() => true);
    final RegistrationKeyPayload registration = await m.keys.generateRegistrationKeys();
    await m.keys.commitRegistrationKeys(registration, 'self');
    final int registeredLastResort = registration.kyberLastResortPreKey!.id;

    // The upload's outcome is unknown (a crash, a timeout): no commit.
    final SignedPreKeyRotationPayload lost = await m.keys.generateSignedPreKeyRotation();

    // A new manager on the same store, as after a restart.
    final SignalCryptoKeyManager restarted = SignalCryptoKeyManager(
      keyGenerator: SignalKeyGenerator(),
      protocolStore: m.store,
      kyberEnabled: () => true,
    );
    expect(await restarted.hasPendingSignedPreKeyRotation(), isTrue);
    expect(await restarted.isKyberCapable(), isTrue, reason: 'the registered last-resort key was accepted');

    final SignedPreKeyRotationPayload retry = await restarted.generateSignedPreKeyRotation();
    expect(_fields(retry), _fields(lost), reason: 'the server may have taken them: the request is the same');
    await restarted.commitSignedPreKeyRotation(retry);
    expect(await restarted.hasPendingSignedPreKeyRotation(), isFalse);

    // Bundles with the registered keys may be in flight.
    expect(await _signedIds(m.store), <int>[registration.signedPreKeyId, lost.signedPreKeyId]);
    expect(await m.store.kyberLastResortPreKeyIds(), <int>[registeredLastResort, lost.kyberLastResortPreKey!.id]);

    // After an accepted rotation the next one makes new keys.
    final SignedPreKeyRotationPayload next = await restarted.generateSignedPreKeyRotation();
    expect(next.signedPreKeyId, retry.signedPreKeyId + 1);
    expect(next.kyberLastResortPreKey!.id, greaterThan(retry.kyberLastResortPreKey!.id));
    await expectLater(restarted.commitSignedPreKeyRotation(retry), throwsStateError, reason: 'only the staged rotation commits');
    await restarted.commitSignedPreKeyRotation(next);
    expect(await _signedIds(m.store), <int>[retry.signedPreKeyId, next.signedPreKeyId]);
    expect(await m.store.kyberLastResortPreKeyIds(), <int>[retry.kyberLastResortPreKey!.id, next.kyberLastResortPreKey!.id]);
  });

  test('rotations that keep failing leave one staged pair, and never count as a key the server took', () async {
    bool enabled = false;
    final _ManagerPair m = await _manager(() => enabled);
    await m.keys.commitRegistrationKeys(await m.keys.generateRegistrationKeys(), 'self');
    enabled = true;

    for (int attempt = 1; attempt <= 3; attempt++) {
      await m.keys.generateSignedPreKeyRotation();
      expect(await m.keys.isKyberCapable(), isFalse, reason: 'after $attempt failed attempts');
      final PreKeyBatchPayload batch = await m.keys.generatePreKeyBatch(count: 3);
      expect(batch.preKeys, hasLength(3));
      expect(batch.kyberPreKeys, isEmpty, reason: 'the server refuses the whole upload with them');
      expect(await _signedIds(m.store), hasLength(2), reason: 'after $attempt failed attempts');
      expect(await m.store.kyberLastResortPreKeyIds(), hasLength(1), reason: 'after $attempt failed attempts');
    }

    await m.keys.commitSignedPreKeyRotation(await m.keys.generateSignedPreKeyRotation());
    expect(await m.keys.isKyberCapable(), isTrue);
    expect((await m.keys.generatePreKeyBatch(count: 3)).kyberPreKeys, hasLength(3));
  });

  test('a device that already holds the keys of several failed rotations does not count them', () async {
    bool enabled = false;
    final _ManagerPair m = await _manager(() => enabled);
    await m.keys.commitRegistrationKeys(await m.keys.generateRegistrationKeys(), 'self');
    enabled = true;
    await _stageAsBefore(m.store, signedPreKeyId: 2, kyberId: 1);
    await _stageAsBefore(m.store, signedPreKeyId: 3, kyberId: 2);
    expect(await m.store.kyberLastResortPreKeyIds(), <int>[1, 2]);

    expect(await m.keys.isKyberCapable(), isFalse);
    expect((await m.keys.generatePreKeyBatch(count: 3)).kyberPreKeys, isEmpty);
  });

  test('a staged pair is handed out again only if it still fits: same identity key, same Kyber setting', () async {
    bool enabled = false;
    final _ManagerPair m = await _manager(() => enabled);
    await m.keys.commitRegistrationKeys(await m.keys.generateRegistrationKeys(), 'self');
    final SignedPreKeyRotationPayload classical = await m.keys.generateSignedPreKeyRotation();
    expect(classical.kyberLastResortPreKey, isNull);

    enabled = true;
    final SignedPreKeyRotationPayload withKyber = await m.keys.generateSignedPreKeyRotation();
    expect(withKyber.kyberLastResortPreKey, isNotNull);
    expect(withKyber.signedPreKeyId, classical.signedPreKeyId + 1);

    // A sign-in of an older version left the marker of the identity key before it.
    await m.store.setLocalIdentityKeyPair(await SignalKeyGenerator().generateIdentityKeyPair());
    final SignedPreKeyRotationPayload afterSignIn = await m.keys.generateSignedPreKeyRotation();
    expect(afterSignIn.signedPreKeyId, withKyber.signedPreKeyId + 1);
    expect(
      Curve.verifySignature(
        (await m.store.getIdentityKeyPair()).getPublicKey().publicKey,
        base64Decode(afterSignIn.publicSignedPreKey),
        base64Decode(afterSignIn.signedPreKeySignature),
      ),
      isTrue,
    );
  });

  test('the age of a pair that waited long counts from when the server took it', () async {
    final _ManagerPair m = await _manager(() => true);
    await m.keys.commitRegistrationKeys(await m.keys.generateRegistrationKeys(), 'self');
    final SignedPreKeyRotationPayload rotation = await m.keys.generateSignedPreKeyRotation();
    final SignedPreKeyRecord staged = await m.store.loadSignedPreKey(rotation.signedPreKeyId);
    final int longAgo = DateTime.now().subtract(const Duration(days: 60)).millisecondsSinceEpoch;
    await m.store.storeSignedPreKey(staged.id, SignedPreKeyRecord(staged.id, Int64(longAgo), staged.getKeyPair(), staged.signature));

    final SignedPreKeyRotationPayload again = await m.keys.generateSignedPreKeyRotation();
    expect(_fields(again), _fields(rotation));
    await m.keys.commitSignedPreKeyRotation(again);

    // An older time would make the next rotation due at once, which removes the keys before this one.
    expect(await m.keys.currentSignedPreKeyTimestampMs(), closeTo(DateTime.now().millisecondsSinceEpoch, 60000));
    expect((await m.store.loadSignedPreKey(staged.id)).signature, staged.signature);
  });

  test('a late answer to a rotation from before a sign-in settles nothing', () async {
    final _ManagerPair m = await _manager(() => true);
    await m.keys.commitRegistrationKeys(await m.keys.generateRegistrationKeys(), 'self');
    final SignedPreKeyRotationPayload before = await m.keys.generateSignedPreKeyRotation();
    await m.keys.commitRegistrationKeys((await m.keys.generateRegistrationKeys()).withoutKyberLastResortPreKey(), 'self');
    final SignedPreKeyRotationPayload open = await m.keys.generateSignedPreKeyRotation();
    expect(open.signedPreKeyId, before.signedPreKeyId, reason: 'ids start again with a sign-in');

    await expectLater(m.keys.commitSignedPreKeyRotation(before), throwsStateError);
    expect(await m.keys.hasPendingSignedPreKeyRotation(), isTrue);
    expect(await m.keys.isKyberCapable(), isFalse);
    await m.keys.commitSignedPreKeyRotation(open);
    expect(await m.keys.isKyberCapable(), isTrue);
  });

  test('a sign-in replaces the older signed and last-resort keys and ends an open rotation', () async {
    final _ManagerPair m = await _manager(() => true);
    await m.keys.commitRegistrationKeys(await m.keys.generateRegistrationKeys(), 'self');
    await m.keys.commitSignedPreKeyRotation(await m.keys.generateSignedPreKeyRotation());
    await m.keys.generateSignedPreKeyRotation();

    // This time the server did not take a Kyber key.
    final RegistrationKeyPayload signIn = (await m.keys.generateRegistrationKeys()).withoutKyberLastResortPreKey();
    await m.keys.commitRegistrationKeys(signIn, 'self');

    expect(await m.keys.hasPendingSignedPreKeyRotation(), isFalse);
    expect(await m.keys.isKyberCapable(), isFalse);
    expect((await m.keys.generatePreKeyBatch(count: 3)).kyberPreKeys, isEmpty);
    expect(await _signedIds(m.store), <int>[signIn.signedPreKeyId]);
    expect(await m.store.kyberLastResortPreKeyIds(), isEmpty);
  });

  test('the first rotation after a sign-in keeps the keys of the sign-in', () async {
    final _ManagerPair m = await _manager(() => true);
    await m.keys.commitRegistrationKeys(await m.keys.generateRegistrationKeys(), 'self');
    await m.keys.commitSignedPreKeyRotation(await m.keys.generateSignedPreKeyRotation());

    final RegistrationKeyPayload signIn = await m.keys.generateRegistrationKeys();
    await m.keys.commitRegistrationKeys(signIn, 'self');
    final SignedPreKeyRotationPayload rotation = await m.keys.generateSignedPreKeyRotation();
    await m.keys.commitSignedPreKeyRotation(rotation);

    // Bundles with the sign-in's keys may be in flight.
    expect(await _signedIds(m.store), <int>[signIn.signedPreKeyId, rotation.signedPreKeyId]);
    expect(
      base64Encode((await m.store.loadSignedPreKey(signIn.signedPreKeyId)).getKeyPair().publicKey.serialize()),
      signIn.publicSignedPreKey,
    );
    expect(await m.store.kyberLastResortPreKeyIds(), <int>[signIn.kyberLastResortPreKey!.id, rotation.kyberLastResortPreKey!.id]);
  });
}
