// AM-1809 — the SQLite store's Kyber prekeys, byte-exact session records and
// the engine marker, including that a whole PQXDH receive commits or rolls
// back as one transaction.
import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_messaging.dart';
import 'package:sqlite3/common.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

const SignalProtocolAddress _alice = SignalProtocolAddress('alice', kSignalDeviceId);
const SignalProtocolAddress _bob = SignalProtocolAddress('bob', kSignalDeviceId);

Future<({SqliteProtocolStore store, SignalKeyDatabase db, RegistrationKeyPayload registration, PreKeyBatchPayload batch})> _device() async {
  final SignalKeyDatabase db = await openTestDatabase();
  final SqliteProtocolStore store = SqliteProtocolStore(dao: db.dao, localRegistrationId: 7);
  final SignalCryptoKeyManager keys = SignalCryptoKeyManager(
    keyGenerator: SignalKeyGenerator(),
    protocolStore: store,
    kyberEnabled: () => true,
  );
  final RegistrationKeyPayload registration = await keys.generateRegistrationKeys();
  await keys.commitRegistrationKeys(registration, 'self');
  final PreKeyBatchPayload batch = await keys.generatePreKeyBatch(count: 2);
  await keys.commitPreKeyBatch(batch);
  return (store: store, db: db, registration: registration, batch: batch);
}

RemotePreKeyData _bundle(RegistrationKeyPayload registration, KyberPreKeyEntry kyber) => RemotePreKeyData(
  publicIdentityKey: registration.publicIdentityKey,
  publicSignedPreKey: registration.publicSignedPreKey,
  signedPreKeySignature: registration.signedPreKeySignature,
  signedPreKeyId: registration.signedPreKeyId,
  publicOneTimePreKey: registration.oneTimePreKeys.first.publicKey,
  oneTimePreKeyId: registration.oneTimePreKeys.first.id,
  kyberPreKeyId: kyber.id,
  publicKyberPreKey: kyber.publicKey,
  kyberPreKeySignature: kyber.signature,
);

void main() {
  test('Kyber prekeys: one-time and last-resort share ids, only one-time keys are consumed', () async {
    final device = await _device();
    addTearDown(device.db.close);
    final SqliteProtocolStore store = device.store;
    final int lastResort = device.registration.kyberLastResortPreKey!.id;
    final List<int> oneTime = <int>[for (final KyberPreKeyEntry key in device.batch.kyberPreKeys) key.id];

    expect(await store.kyberLastResortPreKeyIds(), <int>[lastResort]);
    expect(await store.countKyberPreKeys(), 2);
    expect(oneTime, isNot(contains(lastResort)));
    expect(await store.getLastKyberPreKeyId(), oneTime.last);
    expect(await store.loadKyberPreKey(oneTime.first), isNotNull);
    expect(await store.loadKyberPreKey(999999), isNull);

    await store.markKyberPreKeyUsed(oneTime.first);
    await store.markKyberPreKeyUsed(lastResort);
    expect(await store.loadKyberPreKey(oneTime.first), isNull);
    expect(await store.loadKyberPreKey(lastResort), isNotNull, reason: 'a last-resort key is never consumed');
    expect(await store.countKyberPreKeys(), 1);

    final ResultSet rows = await device.db.dao.selectByType(CypherKeyType.kyberLastResort);
    expect(rows.single['id'], '$lastResort');
  });

  test('the engine marker appears with the first record the Rust engine stores', () async {
    final SignalKeyDatabase db = await openTestDatabase();
    addTearDown(db.close);
    final SqliteProtocolStore store = SqliteProtocolStore(dao: db.dao, localRegistrationId: 7);
    expect(await store.engineMarker(), isNull);

    await store.storeSessionBytes(_bob, Uint8List.fromList(<int>[1, 2, 3]));
    expect(await store.engineMarker(), kSignalEngineMarkerValue);
    expect(await store.loadSessionBytes(_bob), <int>[1, 2, 3], reason: 'session bytes come back unchanged');
    expect(await store.containsSession(_bob), isTrue);

    // A second store on the same database sees it without writing it again.
    expect(await SqliteProtocolStore(dao: db.dao, localRegistrationId: 7).engineMarker(), kSignalEngineMarkerValue);
    expect(utf8.decode((await db.dao.selectByType(CypherKeyType.engineMarker)).single['key'] as Uint8List), kSignalEngineMarkerValue);
  });

  test('a PQXDH receive commits session, identity and both consumed prekeys together', () async {
    final alice = await _device();
    final bob = await _device();
    addTearDown(alice.db.close);
    addTearDown(bob.db.close);
    final KyberPreKeyEntry kyber = bob.batch.kyberPreKeys.first;

    await SignalSessionService(
      protocolStore: alice.store,
    ).buildSession(_bob, PreKeyBundleBuilder().buildFromRemoteData(peerId: 'bob', data: _bundle(bob.registration, kyber)));
    final Uint8List first = await SignalEncryptionService(protocolStore: alice.store).encryptBytes(Uint8List.fromList(<int>[42]), _bob);

    final int ecBefore = await bob.store.countPreKeys();
    final DecryptionResult result = await SignalDecryptionService(protocolStore: bob.store).decryptBytes(first, _alice);
    expect(result.bytes, <int>[42]);
    expect(result.sessionRegenerated, isTrue);

    expect(await bob.store.countPreKeys(), ecBefore - 1);
    expect(await bob.store.loadKyberPreKey(kyber.id), isNull);
    expect(await bob.store.getIdentity(_alice), isNotNull);
    final SignalSessionInfo info = (await SignalSessionService(protocolStore: bob.store).sessionInfo(_alice))!;
    expect(info.sessionVersion, 4);
    expect(info.hasPqRatchet, isTrue);

    // The same PreKey message again is a benign replay: nothing else is consumed.
    await expectLater(
      SignalDecryptionService(protocolStore: bob.store).decryptBytes(first, _alice),
      throwsA(isA<DuplicateMessageException>()),
    );
    expect(await bob.store.countPreKeys(), ecBefore - 1);
    expect(await bob.store.countKyberPreKeys(), 1);
  });

  test('a PreKey message that names a Kyber prekey this device does not hold is a missing prekey, and writes nothing', () async {
    final alice = await _device();
    final bob = await _device();
    addTearDown(alice.db.close);
    addTearDown(bob.db.close);
    final KyberPreKeyEntry kyber = bob.batch.kyberPreKeys.first;
    await SignalSessionService(
      protocolStore: alice.store,
    ).buildSession(_bob, PreKeyBundleBuilder().buildFromRemoteData(peerId: 'bob', data: _bundle(bob.registration, kyber)));
    final Uint8List first = await SignalEncryptionService(protocolStore: alice.store).encryptBytes(Uint8List.fromList(<int>[42]), _bob);

    await bob.store.markKyberPreKeyUsed(kyber.id);
    final int ecBefore = await bob.store.countPreKeys();
    Object? error;
    try {
      await SignalDecryptionService(protocolStore: bob.store).decryptBytes(first, _alice);
    } catch (e) {
      error = e;
    }
    expect(error, isA<InvalidKeyIdException>());
    expect(classifyDecryptFailure(error!), DecryptFailureKind.missingPreKey);
    expect(await bob.store.countPreKeys(), ecBefore);
    expect(await bob.store.containsSession(_alice), isFalse);
  });
}
