import 'dart:typed_data';

import 'package:signal_crypto/signal_types.dart';

import 'signal_identity_key_store.dart';
import 'signal_pre_key_store.dart';
import 'signal_session_store.dart';
import 'signal_signed_pre_key_store.dart';

/// Aggregate store that implements all four Signal Protocol store interfaces.
abstract class SignalProtocolStore implements SignalIdentityKeyStore, SignalPreKeyStore, SignalSignedPreKeyStore, SignalSessionStore {
  /// Persists the local [IdentityKeyPair] produced by [generateRegistrationKeys].
  /// Must match the cached registration material committed alongside pre-keys.
  Future<void> setLocalIdentityKeyPair(IdentityKeyPair identityKeyPair);

  // ── AM-1809: raw records for the Rust engine ────────────────────────────
  //
  // The Rust engine (libsignal v0.110.0) reads and writes serialized records.
  // Session records it writes carry Kyber and SPQR state that
  // the Dart libsignal client does not model, so a store that keeps the bytes
  // must hand them back unchanged: the stores in this package override these
  // with byte-exact implementations. The defaults go through the typed API
  // (protobuf keeps unknown fields) so a store written against the typed
  // interface keeps working.

  /// The serialized session record for [address], or null when none is stored.
  Future<Uint8List?> loadSessionBytes(SignalProtocolAddress address) async {
    if (!await containsSession(address)) return null;
    return (await loadSession(address)).serialize();
  }

  /// Stores a serialized session record for [address].
  Future<void> storeSessionBytes(SignalProtocolAddress address, Uint8List record) =>
      storeSession(address, SessionRecord.fromSerialized(record));

  // ── AM-1809: Kyber prekeys (PQXDH) ──────────────────────────────────────
  //
  // One-time and last-resort Kyber prekeys share one id space. A store that
  // does not override these holds no Kyber keys: the device is then not
  // Kyber-capable and no new session can be started with it (AM-5076).

  /// The serialized `KyberPreKeyRecord` with [kyberPreKeyId] (one-time or
  /// last-resort), or null when it is not stored.
  Future<Uint8List?> loadKyberPreKey(int kyberPreKeyId) async => null;

  /// Stores a Kyber prekey record. [lastResort] keys are never consumed.
  Future<void> storeKyberPreKey(int kyberPreKeyId, Uint8List record, {required bool lastResort}) =>
      throw UnsupportedError('$runtimeType does not store Kyber prekeys');

  /// An incoming PQXDH message used [kyberPreKeyId]: a one-time key is deleted,
  /// a last-resort key stays.
  Future<void> markKyberPreKeyUsed(int kyberPreKeyId) async {}

  /// Number of unconsumed one-time Kyber prekeys.
  Future<int> countKyberPreKeys() async => 0;

  /// Highest Kyber prekey id stored (either kind), or null when none is.
  Future<int?> getLastKyberPreKeyId() async => null;

  /// Ids of the stored last-resort Kyber prekeys, ascending. The highest is
  /// the current one; older ones are kept for messages still in flight.
  Future<List<int>> kyberLastResortPreKeyIds() async => const <int>[];

  /// Removes a last-resort Kyber prekey (a rotation dropping an old one).
  Future<void> removeKyberLastResortPreKey(int kyberPreKeyId) async {}

  // ── AM-1809: pending signed-prekey rotation ─────────────────────────────
  //
  // A rotation stores its new keys before it uploads them, with this marker
  // beside them, and clears the marker once the server has accepted them. A
  // marker that survives a restart means the upload's outcome is unknown.
  // The default keeps it in memory, which is enough for a store that does
  // not outlive the process.

  Uint8List? _pendingKeyRotation;

  /// The opaque marker of a rotation that was staged and not committed.
  Future<Uint8List?> loadPendingKeyRotation() async => _pendingKeyRotation;

  /// Stores the marker, or clears it with null.
  Future<void> storePendingKeyRotation(Uint8List? marker) async {
    _pendingKeyRotation = marker;
  }
}

/// Optional durable operation boundary for stores that support transactions.
/// Callbacks must await every store access and must not call another public
/// session/cipher service, acquire another database, or perform network I/O.
abstract interface class TransactionalProtocolStore {
  Future<T> runProtocolTransaction<T>(Future<T> Function() operation);
}

/// AM-5305 — a store whose commits reach the storage device some time after they return.
abstract interface class WriteThroughProtocolStore {
  /// Returns once everything committed before the call is on the storage device.
  Future<void> writeThrough();
}

/// [WriteThroughProtocolStore.writeThrough] of [store], or `null` for a store without it (in memory, in a browser).
Future<void> Function()? writeThroughOf(SignalProtocolStore store) =>
    store is WriteThroughProtocolStore ? (store as WriteThroughProtocolStore).writeThrough : null;

/// Native SQLite stores commit the entire operation before returning its value.
/// Browser, in-memory, and read-only preview overlays retain their existing
/// behavior; this helper does not promise cross-context safety for those stores.
Future<T> runProtocolTransaction<T>(SignalProtocolStore store, Future<T> Function() operation) {
  if (store is TransactionalProtocolStore) {
    return (store as TransactionalProtocolStore).runProtocolTransaction(operation);
  }
  return operation();
}
