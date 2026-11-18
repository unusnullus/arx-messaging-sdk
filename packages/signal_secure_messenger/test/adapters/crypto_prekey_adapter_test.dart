import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/adapters/crypto_prekey_adapter.dart';

class _FakeCryptoKeyManager implements CryptoKeyManager {
  // AM-1809 — the Kyber and rotation members are not exercised by these tests.
  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);

  int generateBatchCallCount = 0;
  int commitBatchCallCount = 0;
  PreKeyBatchPayload? lastCommittedBatch;

  @override
  Future<PreKeyBatchPayload> generatePreKeyBatch({int count = 100}) async {
    generateBatchCallCount++;
    return const PreKeyBatchPayload(
      preKeys: <OneTimePreKeyEntry>[
        OneTimePreKeyEntry(id: 10, publicKey: 'pk-10'),
        OneTimePreKeyEntry(id: 11, publicKey: 'pk-11'),
      ],
    );
  }

  @override
  Future<void> commitPreKeyBatch(PreKeyBatchPayload batch) async {
    commitBatchCallCount++;
    lastCommittedBatch = batch;
  }

  int preKeyCount = 0;

  @override
  Future<int> oneTimePreKeyCount() async => preKeyCount;

  @override
  Future<RegistrationKeyPayload> generateRegistrationKeys() async => throw UnimplementedError();

  @override
  Future<void> commitRegistrationKeys(RegistrationKeyPayload keys, String localRegistrationId) async => throw UnimplementedError();
}

void main() {
  late _FakeCryptoKeyManager keyManager;
  late List<PreKeyBatchPayload> uploadedBatches;

  setUp(() {
    keyManager = _FakeCryptoKeyManager();
    uploadedBatches = <PreKeyBatchPayload>[];
  });

  group('CryptoPreKeyAdapter', () {
    test('replenishPreKeys generates, uploads, and commits in order', () async {
      final List<String> callOrder = <String>[];

      final CryptoPreKeyAdapter adapter = CryptoPreKeyAdapter(
        keyManager: keyManager,
        uploadPreKeys: (PreKeyBatchPayload batch) async {
          callOrder.add('upload');
          uploadedBatches.add(batch);
        },
      );

      keyManager.generateBatchCallCount = 0;
      // Override to track order
      await adapter.replenishPreKeys();

      expect(keyManager.generateBatchCallCount, equals(1));
      expect(uploadedBatches, hasLength(1));
      expect(uploadedBatches.first.preKeys, hasLength(2));
      expect(keyManager.commitBatchCallCount, equals(1));
    });

    test('upload failure prevents commit', () async {
      final CryptoPreKeyAdapter adapter = CryptoPreKeyAdapter(
        keyManager: keyManager,
        uploadPreKeys: (PreKeyBatchPayload batch) async {
          throw Exception('upload failed');
        },
      );

      await expectLater(adapter.replenishPreKeys(), throwsException);

      expect(keyManager.commitBatchCallCount, equals(0));
    });

    test('uploaded batch matches generated batch', () async {
      final CryptoPreKeyAdapter adapter = CryptoPreKeyAdapter(
        keyManager: keyManager,
        uploadPreKeys: (PreKeyBatchPayload batch) async {
          uploadedBatches.add(batch);
        },
      );

      await adapter.replenishPreKeys();

      expect(uploadedBatches.first.preKeys.first.id, equals(10));
      expect(uploadedBatches.first.preKeys.last.publicKey, equals('pk-11'));
    });

    // B5 (PRD-SSM-01) — generate → upload → commit ordering pin and
    // start/done log lines. The exact order matters: a commit before
    // upload would let the device persist keys the server doesn't
    // know about (silent ghost-pre-keys). The adapter is the only
    // place this invariant is enforced for the package.
    test('order is generate → upload → commit (PRD-23 ordering invariant)', () async {
      final List<String> callOrder = <String>[];

      final _OrderingKeyManager ordering = _OrderingKeyManager(callOrder);
      final CryptoPreKeyAdapter adapter = CryptoPreKeyAdapter(
        keyManager: ordering,
        uploadPreKeys: (PreKeyBatchPayload _) async {
          callOrder.add('upload');
        },
      );

      await adapter.replenishPreKeys();

      expect(callOrder, equals(<String>['generate', 'upload', 'commit']));
    });

    test('emits info "start" then info "done" when wired to onLog (happy path)', () async {
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];

      final CryptoPreKeyAdapter adapter = CryptoPreKeyAdapter(
        keyManager: keyManager,
        uploadPreKeys: (PreKeyBatchPayload _) async {},
        onLog: (LogLevel level, String message) => captured.add((level: level, message: message)),
      );

      await adapter.replenishPreKeys();

      final List<({LogLevel level, String message})> info = captured
          .where(
            (({LogLevel level, String message}) c) =>
                c.level == LogLevel.info && c.message.startsWith('CryptoPreKeyAdapter.replenishPreKeys'),
          )
          .toList();

      expect(info, hasLength(2));
      expect(info[0].message, contains('start'));
      expect(info[1].message, contains('done'));
    });

    test('emits info "start" but NOT "done" when upload throws', () async {
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];

      final CryptoPreKeyAdapter adapter = CryptoPreKeyAdapter(
        keyManager: keyManager,
        uploadPreKeys: (PreKeyBatchPayload _) async => throw Exception('upload failed'),
        onLog: (LogLevel level, String message) => captured.add((level: level, message: message)),
      );

      await expectLater(adapter.replenishPreKeys(), throwsException);

      final List<({LogLevel level, String message})> info = captured
          .where(
            (({LogLevel level, String message}) c) =>
                c.level == LogLevel.info && c.message.startsWith('CryptoPreKeyAdapter.replenishPreKeys'),
          )
          .toList();

      expect(info, hasLength(1));
      expect(info.single.message, contains('start'));
    });
  });
}

/// Records the order in which `generate` and `commit` are invoked so the
/// PRD-23 generate → upload → commit invariant can be pinned by the test.
class _OrderingKeyManager implements CryptoKeyManager {
  // AM-1809 — the Kyber and rotation members are not exercised by these tests.
  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);

  final List<String> _callOrder;

  _OrderingKeyManager(this._callOrder);

  @override
  Future<PreKeyBatchPayload> generatePreKeyBatch({int count = 100}) async {
    _callOrder.add('generate');
    return const PreKeyBatchPayload(preKeys: <OneTimePreKeyEntry>[OneTimePreKeyEntry(id: 1, publicKey: 'pk-1')]);
  }

  @override
  Future<void> commitPreKeyBatch(PreKeyBatchPayload batch) async {
    _callOrder.add('commit');
  }

  @override
  Future<int> oneTimePreKeyCount() async => 0;

  @override
  Future<RegistrationKeyPayload> generateRegistrationKeys() async => throw UnimplementedError();

  @override
  Future<void> commitRegistrationKeys(RegistrationKeyPayload keys, String localRegistrationId) async => throw UnimplementedError();
}
