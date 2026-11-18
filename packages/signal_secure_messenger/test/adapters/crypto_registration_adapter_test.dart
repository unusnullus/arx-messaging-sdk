import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/adapters/crypto_registration_adapter.dart';

class _FakeCryptoKeyManager implements CryptoKeyManager {
  // AM-1809 — the Kyber and rotation members are not exercised by these tests.
  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);

  int generateCallCount = 0;
  int commitCallCount = 0;
  String? lastCommitAddress;
  RegistrationKeyPayload? lastCommittedKeys;

  @override
  Future<RegistrationKeyPayload> generateRegistrationKeys() async {
    generateCallCount++;
    return const RegistrationKeyPayload(
      publicIdentityKey: 'identity-key-b64',
      publicSignedPreKey: 'signed-prekey-b64',
      signedPreKeySignature: 'signature-b64',
      signedPreKeyId: 42,
      oneTimePreKeys: <OneTimePreKeyEntry>[
        OneTimePreKeyEntry(id: 1, publicKey: 'otpk-1-b64'),
        OneTimePreKeyEntry(id: 2, publicKey: 'otpk-2-b64'),
      ],
    );
  }

  @override
  Future<void> commitRegistrationKeys(RegistrationKeyPayload keys, String localAddressId) async {
    commitCallCount++;
    lastCommittedKeys = keys;
    lastCommitAddress = localAddressId;
  }

  @override
  Future<PreKeyBatchPayload> generatePreKeyBatch({int count = 100}) async => throw UnimplementedError();

  @override
  Future<void> commitPreKeyBatch(PreKeyBatchPayload batch) async => throw UnimplementedError();

  @override
  Future<int> oneTimePreKeyCount() async => 0;
}

void main() {
  kyberRegistrationTests();

  late _FakeCryptoKeyManager keyManager;
  late CryptoRegistrationAdapter adapter;

  setUp(() {
    keyManager = _FakeCryptoKeyManager();
    adapter = CryptoRegistrationAdapter(keyManager: keyManager);
  });

  group('CryptoRegistrationAdapter', () {
    test('generateRegistrationFields returns map with expected keys', () async {
      final Map<String, dynamic> fields = await adapter.generateRegistrationFields();

      expect(fields['public_identity_key'], equals('identity-key-b64'));
      expect(fields['public_signed_pre_key'], equals('signed-prekey-b64'));
      expect(fields['signed_pre_key_signature'], equals('signature-b64'));
      expect(fields['signed_pre_key_id'], equals(42));

      final List<dynamic> otpks = fields['one_time_pre_keys'] as List<dynamic>;
      expect(otpks, hasLength(2));
      expect((otpks[0] as Map<String, dynamic>)['public_key'], equals('otpk-1-b64'));
    });

    test('onRegistrationConfirmed commits keys with correct address', () async {
      await adapter.generateRegistrationFields();
      await adapter.onRegistrationConfirmed('reg-123');

      expect(keyManager.commitCallCount, equals(1));
      expect(keyManager.lastCommitAddress, equals('reg-123'));
      expect(keyManager.lastCommittedKeys?.publicIdentityKey, equals('identity-key-b64'));
    });

    test('onRegistrationConfirmed without generate throws StateError', () async {
      await expectLater(adapter.onRegistrationConfirmed('reg-123'), throwsStateError);
    });

    test('onRegistrationConfirmed clears pending keys', () async {
      await adapter.generateRegistrationFields();
      await adapter.onRegistrationConfirmed('reg-1');

      // Second call without generate should fail
      await expectLater(adapter.onRegistrationConfirmed('reg-2'), throwsStateError);
    });

    test('generateRegistrationFields calls keyManager exactly once', () async {
      await adapter.generateRegistrationFields();
      expect(keyManager.generateCallCount, equals(1));
    });

    // B6 (PRD-SSM-01) — onLog wiring assertions for both methods, plus
    // commit-failure pending-keys retention.

    test('generateRegistrationFields emits info log line when wired', () async {
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];
      final CryptoRegistrationAdapter loggingAdapter = CryptoRegistrationAdapter(
        keyManager: keyManager,
        onLog: (LogLevel l, String m) => captured.add((level: l, message: m)),
      );

      await loggingAdapter.generateRegistrationFields();

      expect(
        captured.where(
          (({LogLevel level, String message}) c) =>
              c.level == LogLevel.info && c.message.contains('CryptoRegistrationAdapter.generateRegistrationFields'),
        ),
        hasLength(1),
      );
    });

    test('onRegistrationConfirmed emits info log line when wired', () async {
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];
      final CryptoRegistrationAdapter loggingAdapter = CryptoRegistrationAdapter(
        keyManager: keyManager,
        onLog: (LogLevel l, String m) => captured.add((level: l, message: m)),
      );

      await loggingAdapter.generateRegistrationFields();
      await loggingAdapter.onRegistrationConfirmed('reg-x');

      expect(
        captured.where(
          (({LogLevel level, String message}) c) =>
              c.level == LogLevel.info && c.message.contains('CryptoRegistrationAdapter.onRegistrationConfirmed'),
        ),
        hasLength(1),
      );
    });

    test('commit failure leaves pending keys intact (allows operator retry)', () async {
      // Pin: if `commitRegistrationKeys` throws, the adapter MUST NOT
      // wipe `_pendingKeys`. Otherwise a transient DB write failure
      // would force the operator to re-register with the server (and
      // the server would reject the second register call).
      final _FailingCommitKeyManager failManager = _FailingCommitKeyManager();
      final CryptoRegistrationAdapter retryAdapter = CryptoRegistrationAdapter(keyManager: failManager);

      await retryAdapter.generateRegistrationFields();
      expect(failManager.generateCallCount, equals(1));

      await expectLater(retryAdapter.onRegistrationConfirmed('reg-1'), throwsA(isA<StateError>()));

      // Now allow the next commit to succeed and re-call: it must NOT
      // throw "called without preceding generate" — because the keys
      // are still pending.
      failManager.failNext = false;
      await retryAdapter.onRegistrationConfirmed('reg-1');
      expect(failManager.commitCallCount, equals(1));
      expect(failManager.lastCommitAddress, equals('reg-1'));
    });
  });
}

class _FailingCommitKeyManager implements CryptoKeyManager {
  // AM-1809 — the Kyber and rotation members are not exercised by these tests.
  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);

  bool failNext = true;
  int generateCallCount = 0;
  int commitCallCount = 0;
  String? lastCommitAddress;

  @override
  Future<RegistrationKeyPayload> generateRegistrationKeys() async {
    generateCallCount++;
    return const RegistrationKeyPayload(
      publicIdentityKey: 'i',
      publicSignedPreKey: 's',
      signedPreKeySignature: 'sg',
      signedPreKeyId: 1,
      oneTimePreKeys: <OneTimePreKeyEntry>[],
    );
  }

  @override
  Future<void> commitRegistrationKeys(RegistrationKeyPayload keys, String localRegistrationId) async {
    if (failNext) {
      throw StateError('db down');
    }
    commitCallCount++;
    lastCommitAddress = localRegistrationId;
  }

  @override
  Future<PreKeyBatchPayload> generatePreKeyBatch({int count = 100}) async => throw UnimplementedError();

  @override
  Future<void> commitPreKeyBatch(PreKeyBatchPayload batch) async => throw UnimplementedError();

  @override
  Future<int> oneTimePreKeyCount() async => 0;
}

// ── AM-1809: the Kyber last-resort key ──────────────────────────────────────

class _KyberKeyManager extends _FakeCryptoKeyManager {
  @override
  Future<RegistrationKeyPayload> generateRegistrationKeys() async => const RegistrationKeyPayload(
    publicIdentityKey: 'identity-key-b64',
    publicSignedPreKey: 'signed-prekey-b64',
    signedPreKeySignature: 'signature-b64',
    signedPreKeyId: 1,
    oneTimePreKeys: <OneTimePreKeyEntry>[],
    kyberLastResortPreKey: KyberPreKeyEntry(id: 7, publicKey: 'kyber-b64', signature: 'kyber-sig-b64'),
  );
}

void kyberRegistrationTests() {
  group('CryptoRegistrationAdapter Kyber last-resort key (AM-1809)', () {
    test('a classic registration carries no Kyber field', () async {
      final Map<String, dynamic> fields = await CryptoRegistrationAdapter(keyManager: _FakeCryptoKeyManager()).generateRegistrationFields();
      expect(fields.containsKey(kRegistrationKyberLastResortField), isFalse);
    });

    test('the key is exposed in the wire shape and committed when uploaded', () async {
      final _KyberKeyManager keyManager = _KyberKeyManager();
      final CryptoRegistrationAdapter adapter = CryptoRegistrationAdapter(keyManager: keyManager);
      final Map<String, dynamic> fields = await adapter.generateRegistrationFields();
      expect(fields[kRegistrationKyberLastResortField], <String, Object>{'id': 7, 'key': 'kyber-b64', 'signature': 'kyber-sig-b64'});

      await adapter.onRegistrationConfirmed('addr');
      expect(keyManager.lastCommittedKeys!.kyberLastResortPreKey!.id, 7);
    });

    test('a key the backend did not take is dropped before the commit', () async {
      final _KyberKeyManager keyManager = _KyberKeyManager();
      final CryptoRegistrationAdapter adapter = CryptoRegistrationAdapter(keyManager: keyManager);
      await adapter.generateRegistrationFields();

      adapter.dropPendingKyberLastResortKey();
      await adapter.onRegistrationConfirmed('addr');

      expect(keyManager.lastCommittedKeys!.kyberLastResortPreKey, isNull);
      expect(keyManager.lastCommittedKeys!.publicIdentityKey, 'identity-key-b64');
    });

    test('dropping with nothing pending is a no-op', () {
      CryptoRegistrationAdapter(keyManager: _FakeCryptoKeyManager()).dropPendingKyberLastResortKey();
    });
  });
}
