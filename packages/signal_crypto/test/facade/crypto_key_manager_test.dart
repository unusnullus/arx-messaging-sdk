import 'dart:convert';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide
        InMemoryIdentityKeyStore,
        InMemoryPreKeyStore,
        InMemorySessionStore,
        InMemorySignedPreKeyStore,
        InMemorySignalProtocolStore,
        SignalProtocolStore;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

void main() {
  late SignalCryptoKeyManager keyManager;
  late InMemoryProtocolStore protocolStore;

  setUp(() {
    final IdentityKeyPair keyPair = generateIdentityKeyPair();
    protocolStore = InMemoryProtocolStore(identityKeyPair: keyPair, localAddressId: 1);
    keyManager = SignalCryptoKeyManager(keyGenerator: SignalKeyGenerator(), protocolStore: protocolStore);
  });

  group('SignalCryptoKeyManager', () {
    test('oneTimePreKeyCount reflects committed one-time pre-keys (PRD-235 IT-7)', () async {
      expect(await keyManager.oneTimePreKeyCount(), 0);

      final PreKeyBatchPayload batch = await keyManager.generatePreKeyBatch(count: 25);
      // Generation alone does not persist — the pool count only moves on commit.
      expect(await keyManager.oneTimePreKeyCount(), 0);

      await keyManager.commitPreKeyBatch(batch);
      expect(await keyManager.oneTimePreKeyCount(), 25);
    });

    test('generateRegistrationKeys returns payload with non-empty base64 fields', () async {
      final RegistrationKeyPayload payload = await keyManager.generateRegistrationKeys();

      expect(payload.publicIdentityKey, isNotEmpty);
      expect(payload.publicSignedPreKey, isNotEmpty);
      expect(payload.signedPreKeySignature, isNotEmpty);
      expect(payload.signedPreKeyId, isNonNegative);

      // Verify the fields are valid base64
      expect(() => base64Decode(payload.publicIdentityKey), returnsNormally);
      expect(() => base64Decode(payload.publicSignedPreKey), returnsNormally);
      expect(() => base64Decode(payload.signedPreKeySignature), returnsNormally);
    });

    test('payload has correct number of one-time pre-keys (default 100)', () async {
      final RegistrationKeyPayload payload = await keyManager.generateRegistrationKeys();

      expect(payload.oneTimePreKeys, hasLength(100));
      for (final OneTimePreKeyEntry entry in payload.oneTimePreKeys) {
        expect(entry.id, isNonNegative);
        expect(entry.publicKey, isNotEmpty);
        expect(() => base64Decode(entry.publicKey), returnsNormally);
      }
    });

    test('generatePreKeyBatch returns batch with requested count', () async {
      final PreKeyBatchPayload batch = await keyManager.generatePreKeyBatch(count: 25);

      expect(batch.preKeys, hasLength(25));
      for (final OneTimePreKeyEntry entry in batch.preKeys) {
        expect(entry.id, isNonNegative);
        expect(entry.publicKey, isNotEmpty);
        expect(() => base64Decode(entry.publicKey), returnsNormally);
      }
    });

    test('commitRegistrationKeys persists identity, pre-keys and signed pre-key', () async {
      final RegistrationKeyPayload payload = await keyManager.generateRegistrationKeys();

      await keyManager.commitRegistrationKeys(payload, '1');

      final IdentityKeyPair committed = await protocolStore.getIdentityKeyPair();
      expect(committed.getPublicKey().serialize(), base64Decode(payload.publicIdentityKey));

      expect(await protocolStore.containsSignedPreKey(payload.signedPreKeyId), isTrue);

      for (final OneTimePreKeyEntry entry in payload.oneTimePreKeys) {
        expect(await protocolStore.containsPreKey(entry.id), isTrue);
      }
    });

    test('commitPreKeyBatch persists all pre-keys to store', () async {
      final PreKeyBatchPayload batch = await keyManager.generatePreKeyBatch(count: 10);

      await keyManager.commitPreKeyBatch(batch);

      for (final OneTimePreKeyEntry entry in batch.preKeys) {
        expect(await protocolStore.containsPreKey(entry.id), isTrue);
      }
    });

    test('interleaved generate/commit persist each batch OWN material (AM-1261 replenish race)', () async {
      // Two generates with no commit between them: getLastPreKeyId does not
      // advance until commit, so both batches claim the SAME ids with DIFFERENT
      // key material — exactly the concurrent-replenish collision that a single
      // shared cache used to resolve to the wrong batch (or a StateError).
      final PreKeyBatchPayload a = await keyManager.generatePreKeyBatch(count: 3);
      final PreKeyBatchPayload b = await keyManager.generatePreKeyBatch(count: 3);

      expect(
        a.preKeys.map((OneTimePreKeyEntry e) => e.id).toList(),
        equals(b.preKeys.map((OneTimePreKeyEntry e) => e.id).toList()),
        reason: 'both batches should claim the same ids',
      );
      expect(a.preKeys.first.publicKey, isNot(equals(b.preKeys.first.publicKey)), reason: 'the two batches must be distinct key material');

      // Committing `a` must persist A's keys — not the shared last-generated `b`.
      await keyManager.commitPreKeyBatch(a);
      for (final OneTimePreKeyEntry entry in a.preKeys) {
        final PreKeyRecord stored = await protocolStore.loadPreKey(entry.id);
        expect(
          base64Encode(stored.getKeyPair().publicKey.serialize()),
          equals(entry.publicKey),
          reason: 'commit(a) must store A material for id ${entry.id}',
        );
      }

      // Committing `b` then overwrites the same ids with B's material, proving
      // each commit persists its OWN batch independently of generation order.
      await keyManager.commitPreKeyBatch(b);
      for (final OneTimePreKeyEntry entry in b.preKeys) {
        final PreKeyRecord stored = await protocolStore.loadPreKey(entry.id);
        expect(
          base64Encode(stored.getKeyPair().publicKey.serialize()),
          equals(entry.publicKey),
          reason: 'commit(b) must store B material for id ${entry.id}',
        );
      }
    });

    test('commitRegistrationKeys throws if generate was not called', () async {
      const RegistrationKeyPayload payload = RegistrationKeyPayload(
        publicIdentityKey: 'fake',
        publicSignedPreKey: 'fake',
        signedPreKeySignature: 'fake',
        signedPreKeyId: 1,
        oneTimePreKeys: <OneTimePreKeyEntry>[],
      );

      expect(() => keyManager.commitRegistrationKeys(payload, '1'), throwsA(isA<StateError>()));
    });

    test('commitPreKeyBatch throws if generate was not called', () async {
      const PreKeyBatchPayload batch = PreKeyBatchPayload(preKeys: <OneTimePreKeyEntry>[]);

      expect(() => keyManager.commitPreKeyBatch(batch), throwsA(isA<StateError>()));
    });
  });
}
