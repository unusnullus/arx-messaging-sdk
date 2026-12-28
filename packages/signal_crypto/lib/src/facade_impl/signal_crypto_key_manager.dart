import 'dart:convert';
import 'dart:math' as math;
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart' as rust;
import 'package:fixnum/fixnum.dart' show Int64;
import 'package:signal_crypto/signal_types.dart' as signal;

import '../constants.dart';
import '../facade/crypto_key_manager.dart';
import 'package:pipe_log/pipe_log.dart';
import '../facade/models/pre_key_batch_payload.dart';
import '../facade/models/registration_key_payload.dart';
import '../facade/models/signed_pre_key_rotation_payload.dart';
import '../keys/key_generator.dart';
import '../keys/registration_keys.dart';
import '../protocol/rust_signal_engine.dart';
import '../store/signal_protocol_store.dart';

/// Wraps [SignalKeyGenerator] to produce opaque [RegistrationKeyPayload]
/// and [PreKeyBatchPayload] DTOs that contain no libsignal types.
///
/// Caches raw libsignal key material between generate and commit calls so
/// that the adapter layer only ever handles opaque String/int fields.
class SignalCryptoKeyManager implements CryptoKeyManager {
  final SignalKeyGenerator _keyGenerator;
  final SignalProtocolStore _protocolStore;
  final LogFn? _onLog;
  final bool Function() _kyberEnabled;

  RegistrationKeys? _cachedRegistrationKeys;

  /// AM-1261 — pending pre-key batches keyed by an opaque per-generate token,
  /// replacing a single shared field. Two concurrent replenishes previously
  /// clobbered one shared batch, so [commitPreKeyBatch] persisted a different
  /// batch than the one that had been uploaded — leaving the server and the
  /// local store holding different key material under identical ids (every new
  /// inbound session then failed with "Bad Mac"). Each batch now round-trips
  /// through its own token and [commitPreKeyBatch] can only commit its own.
  final Map<int, _PendingBatch> _pendingPreKeyBatches = <int, _PendingBatch>{};
  int _preKeyBatchSeq = 0;

  /// Highest Kyber prekey id handed out and not yet committed. Kyber ids are
  /// never reused, so two pending generates cannot produce the same id.
  int _lastIssuedKyberId = 0;

  /// Bounds the pending map so a long-lived process that keeps failing the
  /// upload step (generate without a following commit) cannot grow it without
  /// limit. Dropping the oldest abandoned batch never touches a live one.
  static const int _maxPendingPreKeyBatches = 8;

  /// [kyberEnabled] gates every Kyber key this manager generates. It is read
  /// per call. On by default: without a published Kyber prekey no new session
  /// can be started with this device (AM-5076).
  SignalCryptoKeyManager({
    required SignalKeyGenerator keyGenerator,
    required SignalProtocolStore protocolStore,
    LogFn? onLog,
    bool Function()? kyberEnabled,
  }) : _keyGenerator = keyGenerator,
       _protocolStore = protocolStore,
       _onLog = onLog,
       _kyberEnabled = kyberEnabled ?? _always;

  static bool _always() => true;

  @override
  Future<RegistrationKeyPayload> generateRegistrationKeys() async {
    final bool kyber = _kyberEnabled();
    _onLog?.call(LogLevel.info, 'generateRegistrationKeys kyber=$kyber');
    final RegistrationKeys raw = await _keyGenerator.generateRegistrationKeys(kyberLastResortPreKeyId: kyber ? 1 : null);
    _cachedRegistrationKeys = raw;
    final GeneratedKyberPreKey? lastResort = raw.kyberLastResortPreKey;
    return RegistrationKeyPayload(
      publicIdentityKey: base64Encode(raw.publicIdentityKey),
      publicSignedPreKey: base64Encode(raw.publicSignedPreKey),
      signedPreKeySignature: base64Encode(raw.signedPreKeySignature),
      signedPreKeyId: raw.signedPreKeyId,
      oneTimePreKeys: raw.oneTimePreKeys.map(_entry).toList(),
      kyberLastResortPreKey: lastResort == null ? null : _kyberEntry(lastResort),
    );
  }

  @override
  Future<PreKeyBatchPayload> generatePreKeyBatch({int count = kSignalInitialPrekeysAmount}) async {
    _onLog?.call(LogLevel.info, 'generatePreKeyBatch count=$count');

    // Start from the next available ID to avoid overwriting pre-keys that the
    // server has already seen but recipients haven't consumed yet.
    final int? lastId = await _protocolStore.getLastPreKeyId();
    final int startId = lastId != null ? lastId + 1 : 0;
    _onLog?.call(LogLevel.debug, 'generatePreKeyBatch startId=$startId lastStoredId=$lastId');

    final List<signal.PreKeyRecord> rawKeys = await _keyGenerator.generatePreKeys(startId, count);

    // AM-1809 — a Kyber-capable device refills both inventories together: the
    // backend replaces them in one transaction and takes the same count.
    List<GeneratedKyberPreKey> kyberKeys = const <GeneratedKyberPreKey>[];
    if (_kyberEnabled() && await isKyberCapable()) {
      kyberKeys = await _keyGenerator.generateKyberPreKeys(await _protocolStore.getIdentityKeyPair(), await _nextKyberId(count), count);
      _onLog?.call(LogLevel.debug, 'generatePreKeyBatch kyberStartId=${kyberKeys.first.id} kyberCount=${kyberKeys.length}');
    }

    // AM-1261 — stash the raw records under a unique token and hand the token
    // back on the payload so the matching [commitPreKeyBatch] persists exactly
    // this batch, never one a concurrent generate replaced.
    if (_pendingPreKeyBatches.length >= _maxPendingPreKeyBatches) {
      final int oldest = _pendingPreKeyBatches.keys.reduce(math.min);
      _pendingPreKeyBatches.remove(oldest);
      _onLog?.call(LogLevel.warn, 'generatePreKeyBatch: dropped abandoned pending batch');
    }
    final int token = ++_preKeyBatchSeq;
    _pendingPreKeyBatches[token] = _PendingBatch(rawKeys, kyberKeys);

    return PreKeyBatchPayload(batchToken: token, preKeys: rawKeys.map(_entry).toList(), kyberPreKeys: kyberKeys.map(_kyberEntry).toList());
  }

  @override
  Future<void> commitRegistrationKeys(RegistrationKeyPayload keys, String localAddressId) async {
    final RegistrationKeys? cached = _cachedRegistrationKeys;
    if (cached == null) {
      _onLog?.call(LogLevel.error, 'commitRegistrationKeys: no cached keys');
      throw StateError(
        'commitRegistrationKeys called without a preceding '
        'generateRegistrationKeys call.',
      );
    }
    _onLog?.call(LogLevel.info, 'commitRegistrationKeys kyber=${keys.kyberLastResortPreKey != null}');
    // Stored only when the caller commits it: a payload stripped of the key
    // (the server did not take it) must not leave the device believing it is
    // Kyber-capable.
    final GeneratedKyberPreKey? lastResort = keys.kyberLastResortPreKey == null ? null : cached.kyberLastResortPreKey;
    await runProtocolTransaction(_protocolStore, () async {
      await _protocolStore.setLocalIdentityKeyPair(cached.identityKeyPair);
      await _protocolStore.storeSignedPreKey(cached.signedPreKeyId, cached.signedPreKeyRecord);
      for (final signal.PreKeyRecord pk in cached.oneTimePreKeys) {
        await _protocolStore.storePreKey(pk.id, pk);
      }
      if (lastResort != null) {
        await _protocolStore.storeKyberPreKey(lastResort.id, lastResort.record, lastResort: true);
      }
      // AM-5443 — the server holds only these keys now. Older ones, and a
      // rotation still pending, belong to the identity key replaced here:
      // no first message to them can be read any more.
      for (final signal.SignedPreKeyRecord record in await _protocolStore.loadSignedPreKeys()) {
        if (record.id != cached.signedPreKeyId) await _protocolStore.removeSignedPreKey(record.id);
      }
      for (final int id in await _protocolStore.kyberLastResortPreKeyIds()) {
        if (id != lastResort?.id) await _protocolStore.removeKyberLastResortPreKey(id);
      }
      await _protocolStore.storePendingKeyRotation(null);
    });
    _cachedRegistrationKeys = null;
  }

  @override
  Future<void> commitPreKeyBatch(PreKeyBatchPayload batch) async {
    final Object? token = batch.batchToken;
    final _PendingBatch? pending = token is int ? _pendingPreKeyBatches.remove(token) : null;
    if (pending == null) {
      _onLog?.call(LogLevel.error, 'commitPreKeyBatch: no pending batch');
      throw StateError(
        'commitPreKeyBatch called without a matching preceding '
        'generatePreKeyBatch call.',
      );
    }
    _onLog?.call(LogLevel.info, 'commitPreKeyBatch size=${pending.preKeys.length} kyber=${pending.kyberPreKeys.length}');
    await runProtocolTransaction(_protocolStore, () async {
      for (final signal.PreKeyRecord pk in pending.preKeys) {
        await _protocolStore.storePreKey(pk.id, pk);
      }
      for (final GeneratedKyberPreKey key in pending.kyberPreKeys) {
        await _protocolStore.storeKyberPreKey(key.id, key.record, lastResort: false);
      }
    });
  }

  @override
  Future<int> oneTimePreKeyCount() => _protocolStore.countPreKeys();

  @override
  Future<bool> isKyberCapable() async {
    // AM-5443 — while a rotation is pending, only the key before it is known to
    // be on the server, not the ones of earlier attempts.
    final _StagedRotation? staged = await _stagedRotation();
    if (staged != null) return staged.previousKyberLastResortId != null;
    return (await _protocolStore.kyberLastResortPreKeyIds()).isNotEmpty;
  }

  @override
  Future<int> kyberPreKeyCount() => _protocolStore.countKyberPreKeys();

  @override
  Future<int?> currentSignedPreKeyTimestampMs() async {
    final _StagedRotation? staged = await _stagedRotation();
    if (staged == null) {
      return (await _newestSignedPreKey())?.timestamp.toInt();
    }
    return await _protocolStore.containsSignedPreKey(staged.previousSignedPreKeyId)
        ? (await _protocolStore.loadSignedPreKey(staged.previousSignedPreKeyId)).timestamp.toInt()
        : null;
  }

  @override
  Future<bool> hasPendingSignedPreKeyRotation() async => await _stagedRotation() != null;

  @override
  Future<SignedPreKeyRotationPayload> generateSignedPreKeyRotation() async {
    final signal.IdentityKeyPair identity = await _protocolStore.getIdentityKeyPair();
    final SignedPreKeyRotationPayload? pending = await _pendingRotationPayload(identity);
    if (pending != null) {
      _onLog?.call(LogLevel.info, 'generateSignedPreKeyRotation: again signedPreKeyId=${pending.signedPreKeyId}');
      return pending;
    }
    final int signedPreKeyId = ((await _newestSignedPreKey())?.id ?? 0) + 1;
    final signal.SignedPreKeyRecord signed = await _keyGenerator.generateSignedPreKey(identity, signedPreKeyId);
    final GeneratedKyberPreKey? lastResort = _kyberEnabled()
        ? (await _keyGenerator.generateKyberPreKeys(identity, await _nextKyberId(1), 1)).single
        : null;
    _onLog?.call(
      LogLevel.info,
      'generateSignedPreKeyRotation signedPreKeyId=$signedPreKeyId kyberLastResortId=${lastResort?.id ?? 'none'}',
    );

    await runProtocolTransaction(_protocolStore, () async {
      // A rotation left pending keeps its own "previous" keys: the server may
      // still hold those, so they stay until a rotation has been accepted.
      final _StagedRotation? earlier = await _stagedRotation();
      final List<int> lastResortIds = await _protocolStore.kyberLastResortPreKeyIds();
      final _StagedRotation staged = _StagedRotation(
        signedPreKeyId: signedPreKeyId,
        previousSignedPreKeyId: earlier?.previousSignedPreKeyId ?? signedPreKeyId - 1,
        kyberLastResortId: lastResort?.id,
        previousKyberLastResortId: earlier != null
            ? earlier.previousKyberLastResortId
            : (lastResortIds.isEmpty ? null : lastResortIds.last),
      );
      await _protocolStore.storeSignedPreKey(signedPreKeyId, signed);
      if (lastResort != null) {
        await _protocolStore.storeKyberPreKey(lastResort.id, lastResort.record, lastResort: true);
      }
      await _protocolStore.storePendingKeyRotation(staged.encode());
    });

    return _rotationPayload(identity, signed, lastResort);
  }

  /// AM-5443 — the staged rotation again, or null when there is none to hand
  /// out: its upload failed or was never answered, and repeating the same keys
  /// is right in both cases. Not when the Kyber setting changed since, or when
  /// another identity key signed it (a sign-in of an older version kept the
  /// marker of the identity key before it).
  Future<SignedPreKeyRotationPayload?> _pendingRotationPayload(signal.IdentityKeyPair identity) async {
    final _StagedRotation? staged = await _stagedRotation();
    if (staged == null || (staged.kyberLastResortId != null) != _kyberEnabled()) return null;
    if (!await _protocolStore.containsSignedPreKey(staged.signedPreKeyId)) return null;
    await RustSignalEngine.ensureInitialized();
    final signal.SignedPreKeyRecord signed = await _protocolStore.loadSignedPreKey(staged.signedPreKeyId);
    final Uint8List publicKey = signed.getKeyPair().publicKey.serialize();
    if (!signal.Curve.verifySignature(identity.getPublicKey().publicKey, publicKey, signed.signature)) return null;

    final int? lastResortId = staged.kyberLastResortId;
    if (lastResortId == null) return _rotationPayload(identity, signed, null);
    final Uint8List? record = await _protocolStore.loadKyberPreKey(lastResortId);
    if (record == null) return null;
    final rust.KeyRecordInfo info = rust.kyberPreKeyRecordInfo(record: record);
    return _rotationPayload(
      identity,
      signed,
      GeneratedKyberPreKey(id: lastResortId, record: record, publicKey: info.publicKey, signature: info.signature),
    );
  }

  SignedPreKeyRotationPayload _rotationPayload(
    signal.IdentityKeyPair identity,
    signal.SignedPreKeyRecord signed,
    GeneratedKyberPreKey? lastResort,
  ) => SignedPreKeyRotationPayload(
    publicIdentityKey: base64Encode(identity.getPublicKey().serialize()),
    publicSignedPreKey: base64Encode(signed.getKeyPair().publicKey.serialize()),
    signedPreKeySignature: base64Encode(signed.signature),
    signedPreKeyId: signed.id,
    kyberLastResortPreKey: lastResort == null ? null : _kyberEntry(lastResort),
  );

  @override
  Future<void> commitSignedPreKeyRotation(SignedPreKeyRotationPayload rotation) async {
    await runProtocolTransaction(_protocolStore, () async {
      final _StagedRotation? staged = await _stagedRotation();
      final signal.SignedPreKeyRecord? signed = staged == null || staged.signedPreKeyId != rotation.signedPreKeyId
          ? null
          : await _protocolStore.loadSignedPreKey(staged.signedPreKeyId);
      // The key as well as the id: ids start again with a sign-in.
      if (staged == null || signed == null || base64Encode(signed.getKeyPair().publicKey.serialize()) != rotation.publicSignedPreKey) {
        throw StateError('commitSignedPreKeyRotation: signed prekey ${rotation.signedPreKeyId} is not the staged rotation.');
      }
      _onLog?.call(
        LogLevel.info,
        'commitSignedPreKeyRotation signedPreKeyId=${staged.signedPreKeyId} kyberLastResortId=${staged.kyberLastResortId ?? 'none'}',
      );
      // AM-5443 — a pair may wait long until the server takes it. Its age counts
      // from here, or the next rotation would be due at once and remove the keys
      // the server handed out until now.
      await _protocolStore.storeSignedPreKey(
        signed.id,
        signal.SignedPreKeyRecord(signed.id, Int64(DateTime.now().millisecondsSinceEpoch), signed.getKeyPair(), signed.signature),
      );
      // A peer may still hold a bundle with the keys this rotation replaced,
      // so those stay; anything older goes.
      for (final signal.SignedPreKeyRecord record in await _protocolStore.loadSignedPreKeys()) {
        if (record.id < staged.previousSignedPreKeyId) {
          await _protocolStore.removeSignedPreKey(record.id);
        }
      }
      final int? previousLastResort = staged.previousKyberLastResortId;
      if (staged.kyberLastResortId != null && previousLastResort != null) {
        for (final int id in await _protocolStore.kyberLastResortPreKeyIds()) {
          if (id < previousLastResort) {
            await _protocolStore.removeKyberLastResortPreKey(id);
          }
        }
      }
      await _protocolStore.storePendingKeyRotation(null);
    });
  }

  Future<_StagedRotation?> _stagedRotation() async {
    final List<int>? marker = await _protocolStore.loadPendingKeyRotation();
    return marker == null ? null : _StagedRotation.decode(marker);
  }

  Future<signal.SignedPreKeyRecord?> _newestSignedPreKey() async {
    signal.SignedPreKeyRecord? current;
    for (final signal.SignedPreKeyRecord record in await _protocolStore.loadSignedPreKeys()) {
      if (current == null || record.id > current.id) current = record;
    }
    return current;
  }

  /// First of [count] fresh Kyber prekey ids: above everything stored and
  /// everything already handed to a pending upload.
  Future<int> _nextKyberId(int count) async {
    final int start = math.max(await _protocolStore.getLastKyberPreKeyId() ?? 0, _lastIssuedKyberId) + 1;
    _lastIssuedKyberId = start + count - 1;
    return start;
  }

  OneTimePreKeyEntry _entry(signal.PreKeyRecord pk) =>
      OneTimePreKeyEntry(id: pk.id, publicKey: base64Encode(pk.getKeyPair().publicKey.serialize()));

  KyberPreKeyEntry _kyberEntry(GeneratedKyberPreKey key) =>
      KyberPreKeyEntry(id: key.id, publicKey: base64Encode(key.publicKey), signature: base64Encode(key.signature));
}

class _PendingBatch {
  final List<signal.PreKeyRecord> preKeys;
  final List<GeneratedKyberPreKey> kyberPreKeys;

  const _PendingBatch(this.preKeys, this.kyberPreKeys);
}

/// The marker of a staged rotation: the keys it added and the ones the
/// server held before it.
class _StagedRotation {
  final int signedPreKeyId;
  final int previousSignedPreKeyId;
  final int? kyberLastResortId;
  final int? previousKyberLastResortId;

  const _StagedRotation({
    required this.signedPreKeyId,
    required this.previousSignedPreKeyId,
    required this.kyberLastResortId,
    required this.previousKyberLastResortId,
  });

  Uint8List encode() => utf8.encode(
    jsonEncode(<String, int?>{
      'spk': signedPreKeyId,
      'prev_spk': previousSignedPreKeyId,
      'kyber': kyberLastResortId,
      'prev_kyber': previousKyberLastResortId,
    }),
  );

  static _StagedRotation decode(List<int> marker) {
    final Map<String, dynamic> json = jsonDecode(utf8.decode(marker)) as Map<String, dynamic>;
    return _StagedRotation(
      signedPreKeyId: json['spk'] as int,
      previousSignedPreKeyId: json['prev_spk'] as int,
      kyberLastResortId: json['kyber'] as int?,
      previousKyberLastResortId: json['prev_kyber'] as int?,
    );
  }
}
