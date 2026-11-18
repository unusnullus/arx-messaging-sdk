import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySenderKeyStore;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

/// Counts [deleteSenderKey] calls so a test can prove the IT-2 repair path
/// deletes the stale state (vs the IT-9 skip, which must not).
class _DeleteCountingSenderKeyStore extends InMemorySenderKeyStore {
  int deleteCount = 0;

  @override
  Future<void> deleteSenderKey(SenderKeyName senderKeyName) async {
    deleteCount++;
    await super.deleteSenderKey(senderKeyName);
  }
}

void main() {
  const SenderKeyName aliceName = SenderKeyName('group-1', SignalProtocolAddress('alice', 1));

  late InMemorySenderKeyStore store;
  late SkdmService service;

  setUp(() {
    store = InMemorySenderKeyStore();
    service = SkdmService(senderKeyStore: store);
  });

  group('SkdmService', () {
    test('createDistributionMessage generates and stores the sender key on first call', () async {
      expect(await store.containsSenderKey(aliceName), isFalse);

      final Uint8List skdm = await service.createDistributionMessage(aliceName);

      expect(skdm, isNotEmpty);
      expect(await store.containsSenderKey(aliceName), isTrue);
    });

    test('createDistributionMessage is idempotent — no rotation on repeat calls', () async {
      final Uint8List first = await service.createDistributionMessage(aliceName);
      final Uint8List second = await service.createDistributionMessage(aliceName);

      // Same key at the same (unadvanced) iteration → identical distribution bytes.
      expect(second, equals(first));
    });

    test('returned bytes are a wire-valid SenderKeyDistributionMessage', () async {
      final Uint8List skdm = await service.createDistributionMessage(aliceName);

      // Deserializing then re-serializing reproduces the bytes — the wire
      // format survives a round-trip.
      final SenderKeyDistributionMessageWrapper parsed = SenderKeyDistributionMessageWrapper.fromSerialized(skdm);
      expect(parsed.serialize(), equals(skdm));
    });

    test('processDistributionMessage stores the sender key in the receiver store', () async {
      // Alice builds her SKDM in her own store.
      final InMemorySenderKeyStore aliceStore = InMemorySenderKeyStore();
      final Uint8List skdm = await SkdmService(senderKeyStore: aliceStore).createDistributionMessage(aliceName);

      // Bob processes it into his initially empty store.
      expect(await store.containsSenderKey(aliceName), isFalse);
      await service.processDistributionMessage(aliceName, skdm);
      expect(await store.containsSenderKey(aliceName), isTrue);
    });

    test('hasSenderKey reports false before creation and true after', () async {
      expect(await service.hasSenderKey(aliceName), isFalse);
      await service.createDistributionMessage(aliceName);
      expect(await service.hasSenderKey(aliceName), isTrue);
    });

    group('PRD-235 IT-9 — re-process guard', () {
      test('re-processing a known sender key is a no-op — the stored record is untouched', () async {
        final InMemorySenderKeyStore aliceStore = InMemorySenderKeyStore();
        final Uint8List skdm = await SkdmService(senderKeyStore: aliceStore).createDistributionMessage(aliceName);

        await service.processDistributionMessage(aliceName, skdm);
        final Uint8List afterFirst = (await store.loadSenderKey(aliceName)).serialize();

        // A re-broadcast of the SAME key id must NOT addFirst() a shadowing
        // state — the stored record is byte-identical to before.
        await service.processDistributionMessage(aliceName, skdm);
        final Uint8List afterSecond = (await store.loadSenderKey(aliceName)).serialize();

        expect(afterSecond, equals(afterFirst));
      });

      test('a genuinely new key id under the same name is still processed', () async {
        final Uint8List skdm1 = await SkdmService(senderKeyStore: InMemorySenderKeyStore()).createDistributionMessage(aliceName);
        final Uint8List skdm2 = await SkdmService(senderKeyStore: InMemorySenderKeyStore()).createDistributionMessage(aliceName);
        final int id1 = SenderKeyDistributionMessageWrapper.fromSerialized(skdm1).id;
        final int id2 = SenderKeyDistributionMessageWrapper.fromSerialized(skdm2).id;
        // Distinct random key ids — the whole point of the "new key" path.
        expect(id2, isNot(equals(id1)));

        await service.processDistributionMessage(aliceName, skdm1);
        await service.processDistributionMessage(aliceName, skdm2);

        // The new key was NOT skipped: both ids are retained in the record.
        final SenderKeyRecord record = await store.loadSenderKey(aliceName);
        expect(() => record.getSenderKeyStateById(id1), returnsNormally);
        expect(() => record.getSenderKeyStateById(id2), returnsNormally);
      });
    });

    group('PRD-261 IT-2 — usability-aware skip-guard (replaceUnusableState)', () {
      test('default (false) keeps the IT-9 skip — no delete, the stored (backlog) state is preserved', () async {
        final _DeleteCountingSenderKeyStore counting = _DeleteCountingSenderKeyStore();
        final SkdmService svc = SkdmService(senderKeyStore: counting);
        final Uint8List skdm = await SkdmService(senderKeyStore: InMemorySenderKeyStore()).createDistributionMessage(aliceName);

        await svc.processDistributionMessage(aliceName, skdm);
        final Uint8List afterFirst = (await counting.loadSenderKey(aliceName)).serialize();

        await svc.processDistributionMessage(aliceName, skdm); // default: replaceUnusableState = false

        expect(counting.deleteCount, 0, reason: 'the IT-9 skip must never delete a stored chain');
        expect((await counting.loadSenderKey(aliceName)).serialize(), equals(afterFirst), reason: 'stored (backlog) state preserved');
      });

      test('replaceUnusableState:true drops the stale state for a known keyId before re-adopting (no shadow)', () async {
        final _DeleteCountingSenderKeyStore counting = _DeleteCountingSenderKeyStore();
        final SkdmService svc = SkdmService(senderKeyStore: counting);
        final Uint8List skdm = await SkdmService(senderKeyStore: InMemorySenderKeyStore()).createDistributionMessage(aliceName);

        await svc.processDistributionMessage(aliceName, skdm);
        expect(counting.deleteCount, 0);

        await svc.processDistributionMessage(aliceName, skdm, replaceUnusableState: true);

        expect(counting.deleteCount, 1, reason: 'the proven-unusable stale state is deleted before re-adopting (no addFirst shadow)');
        expect(await counting.containsSenderKey(aliceName), isTrue, reason: 're-adopted the fresh SKDM');
      });

      test('replaceUnusableState:true with NO stored state adopts normally, without deleting', () async {
        final _DeleteCountingSenderKeyStore counting = _DeleteCountingSenderKeyStore();
        final SkdmService svc = SkdmService(senderKeyStore: counting);
        final Uint8List skdm = await SkdmService(senderKeyStore: InMemorySenderKeyStore()).createDistributionMessage(aliceName);

        await svc.processDistributionMessage(aliceName, skdm, replaceUnusableState: true);

        expect(counting.deleteCount, 0, reason: 'nothing to replace → no delete');
        expect(await counting.containsSenderKey(aliceName), isTrue);
      });

      test('a re-adopted chain is USABLE — Alice’s message decrypts on the receiver after a replace (real crypto)', () async {
        final InMemorySenderKeyStore aliceStore = InMemorySenderKeyStore();
        final SkdmService aliceSkdm = SkdmService(senderKeyStore: aliceStore);
        final GroupEncryptionService aliceEnc = GroupEncryptionService(senderKeyStore: aliceStore);
        final GroupDecryptionService bobDec = GroupDecryptionService(senderKeyStore: store);

        final Uint8List skdm = await aliceSkdm.createDistributionMessage(aliceName);
        await service.processDistributionMessage(aliceName, skdm);
        // The host re-processes with the repair flag after a nack; the resulting
        // chain must still decrypt Alice — a repair yields a working chain.
        await service.processDistributionMessage(aliceName, skdm, replaceUnusableState: true);

        final Uint8List plaintext = Uint8List.fromList(utf8.encode('after repair'));
        final Uint8List ciphertext = await aliceEnc.encryptBytes(plaintext, aliceName);
        expect(await bobDec.decryptBytes(ciphertext, aliceName), equals(plaintext), reason: 'the re-adopted chain decrypts Alice');
      });
    });
  });
}
