// AM-1809 — Kyber prekeys and signed-prekey rotation in the key manager, and
// the rollout switch that keeps every Kyber field out until it is on.
import 'dart:convert';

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

  test('rotation left pending: every key the server may hold survives until a rotation is accepted', () async {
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
    expect(retry.signedPreKeyId, lost.signedPreKeyId + 1);
    expect(retry.kyberLastResortPreKey!.id, greaterThan(lost.kyberLastResortPreKey!.id));
    await expectLater(restarted.commitSignedPreKeyRotation(lost), throwsStateError, reason: 'only the staged rotation commits');
    await restarted.commitSignedPreKeyRotation(retry);

    // The server held either the registered keys or the lost rotation's: both stay.
    for (final int id in <int>[registration.signedPreKeyId, lost.signedPreKeyId, retry.signedPreKeyId]) {
      expect(await m.store.containsSignedPreKey(id), isTrue, reason: 'signed prekey $id');
    }
    expect(await m.store.kyberLastResortPreKeyIds(), <int>[
      registeredLastResort,
      lost.kyberLastResortPreKey!.id,
      retry.kyberLastResortPreKey!.id,
    ]);

    // One more accepted rotation settles it: only the last two generations remain.
    final SignedPreKeyRotationPayload next = await restarted.generateSignedPreKeyRotation();
    await restarted.commitSignedPreKeyRotation(next);
    expect(await m.store.containsSignedPreKey(registration.signedPreKeyId), isFalse);
    expect(await m.store.containsSignedPreKey(lost.signedPreKeyId), isFalse);
    expect(await m.store.containsSignedPreKey(retry.signedPreKeyId), isTrue);
    expect(await m.store.kyberLastResortPreKeyIds(), <int>[retry.kyberLastResortPreKey!.id, next.kyberLastResortPreKey!.id]);
  });
}
