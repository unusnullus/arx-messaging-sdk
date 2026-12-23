import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:signal_crypto/signal_types.dart';
import 'package:signal_crypto/src/facade/identity_change_decisions.dart';
import 'package:signal_crypto/src/facade/models/identity_change.dart';
import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:signal_crypto/src/persistence/identity_change_record.dart';
import 'package:signal_crypto/src/protocol/session_crypto_mutex.dart';
import 'package:sqlite3/common.dart';
import 'package:sqlite_async/sqlite_async.dart';

/// Durable trust decisions inside one account's Signal key database.
///
/// This is the storage foundation for AM-3192, not an automatic approval policy.
/// AM-3208 does not activate it in live protocol paths. AM-3210 serializes its
/// mutations with protocol services through [sessionCryptoMutex]. Public
/// mutations acquire that non-reentrant lock themselves; do not call them from
/// inside another operation holding it. AM-3224 wraps native protocol services
/// in a transaction on the same SQLite file, so decisions cannot interleave
/// with their reads/ratchet writes across isolates. Raw cipher callers and web
/// stores need their own coordination; live blocking/approval remains deferred.
///
/// [peerId] values are the exact device-qualified names used by Arx's identity
/// and session stores (for example registrationId::installationToken). Signal's
/// integer device ID is not a separate storage key in those existing stores.
class SqliteIdentityChangeStore implements IdentityChangeDecisions {
  final SqliteConnection _db;
  final Random _random = Random.secure();

  SqliteIdentityChangeStore(this._db);

  /// Records a candidate without modifying the trusted identity or session.
  /// Duplicate observations retain their revision and a user's rejection.
  /// A different candidate replaces the pending decision with a new revision.
  /// Returns null for the already trusted key; this never clears a pending row.
  /// First-use identities are outside this API and require a separate policy.
  @override
  Future<IdentityChange?> observe(String peerId, IdentityKey candidate) {
    IdentityChangeRecord.validatePeerId(peerId);
    final Uint8List candidateBytes = IdentityChangeRecord.validatePublicKey(Uint8List.fromList(candidate.serialize()));
    return sessionCryptoMutex.run(peerId, () => _observeLocked(peerId, candidateBytes));
  }

  Future<IdentityChange?> _observeLocked(String peerId, Uint8List candidateBytes) {
    return _withoutSqlDetails(
      () => _db.writeTransaction((SqliteWriteContext tx) async {
        final Uint8List local = await _localIdentity(tx);
        final Uint8List? trusted = await _readKey(tx, peerId, CypherKeyType.identity);
        if (trusted == null) {
          throw StateError('An established peer identity is required');
        }
        IdentityChangeRecord.validatePublicKey(trusted);
        final IdentityChange? previous = await _readChange(tx, peerId);
        if (IdentityChangeRecord.sameBytes(trusted, candidateBytes)) {
          return null;
        }
        if (previous != null &&
            IdentityChangeRecord.sameBytes(previous.localIdentityKey, local) &&
            IdentityChangeRecord.sameBytes(previous.trustedIdentityKey, trusted) &&
            IdentityChangeRecord.sameBytes(previous.candidateIdentityKey, candidateBytes)) {
          return previous;
        }
        // Random revisions prevent ABA approvals even after a decision is deleted
        // and the same pair of public keys is observed again. Not a secret/token
        // of authority: decisions also compare the full snapshot and current pin.
        final String revision = base64UrlEncode(List<int>.generate(32, (_) => _random.nextInt(256)));
        final IdentityChange change = IdentityChange(
          peerId: peerId,
          revision: revision,
          status: IdentityChangeStatus.pending,
          localIdentityKey: local,
          trustedIdentityKey: trusted,
          candidateIdentityKey: candidateBytes,
        );
        await _saveChange(tx, change);
        return change;
      }),
    );
  }

  /// Reads the decision, including a rejection or a stale local-key generation.
  /// A stale record must not be treated by callers as permission to use TOFU.
  @override
  Future<IdentityChange?> get(String peerId) {
    IdentityChangeRecord.validatePeerId(peerId);
    return _withoutSqlDetails(() => _readChange(_db, peerId));
  }

  /// Accepts exactly the decision the user saw and invalidates its old session.
  /// Returns false for any stale snapshot, including a concurrent rejection.
  /// To reconsider a rejection, display that fresh rejected snapshot first.
  /// No prekey, local key, other peer, or group key is modified.
  @override
  Future<bool> accept(IdentityChange expected) => _decide(expected, accept: true);

  /// Keeps the trusted identity/session and durably rejects this candidate.
  /// Repeated observations cannot undo rejection. A duplicate rejection of the
  /// same rejected snapshot is idempotent; a stale pending snapshot is refused.
  @override
  Future<bool> reject(IdentityChange expected) => _decide(expected, accept: false);

  Future<bool> _decide(IdentityChange expected, {required bool accept}) {
    IdentityChangeRecord.validatePeerId(expected.peerId);
    return sessionCryptoMutex.run(expected.peerId, () => _decideLocked(expected, accept: accept));
  }

  Future<bool> _decideLocked(IdentityChange expected, {required bool accept}) {
    return _withoutSqlDetails(
      () => _db.writeTransaction((SqliteWriteContext tx) async {
        final IdentityChange? current = await _readChange(tx, expected.peerId);
        if (current == null || !IdentityChangeRecord.sameSnapshot(current, expected)) {
          return false;
        }
        final Uint8List local = await _localIdentity(tx);
        final Uint8List? trusted = await _readKey(tx, current.peerId, CypherKeyType.identity);
        if (!IdentityChangeRecord.sameBytes(local, current.localIdentityKey) ||
            trusted == null ||
            !IdentityChangeRecord.sameBytes(trusted, current.trustedIdentityKey)) {
          return false;
        }
        if (accept) {
          await tx.execute('UPDATE CypherKey SET key = ? WHERE id = ? AND type = ?', <Object?>[
            current.candidateIdentityKey,
            current.peerId,
            CypherKeyType.identity.value,
          ]);
          await tx.execute('DELETE FROM CypherKey WHERE id = ? AND type IN (?, ?)', <Object?>[
            current.peerId,
            CypherKeyType.session.value,
            CypherKeyType.identityDecision.value,
          ]);
        } else {
          await _saveChange(
            tx,
            IdentityChange(
              peerId: current.peerId,
              revision: current.revision,
              status: IdentityChangeStatus.rejected,
              localIdentityKey: current.localIdentityKey,
              trustedIdentityKey: current.trustedIdentityKey,
              candidateIdentityKey: current.candidateIdentityKey,
            ),
          );
        }
        return true;
      }),
    );
  }

  Future<Uint8List> _localIdentity(SqliteReadContext tx) async {
    final Uint8List? pair = await _readKey(tx, '__local__', CypherKeyType.identity);
    if (pair == null) {
      throw StateError('A local identity is required');
    }
    // Persist only the public identity in the decision, never duplicate the
    // private key pair from the existing __local__ row.
    return IdentityChangeRecord.localIdentity(pair);
  }

  Future<Uint8List?> _readKey(SqliteReadContext tx, String id, CypherKeyType type) async {
    final Row? row = await tx.getOptional('SELECT key FROM CypherKey WHERE id = ? AND type = ?', <Object?>[id, type.value]);
    if (row == null) {
      return null;
    }
    final Object? bytes = row['key'];
    if (bytes is! Uint8List) {
      throw const FormatException('Invalid key record');
    }
    return bytes;
  }

  Future<IdentityChange?> _readChange(SqliteReadContext tx, String peerId) async {
    final Uint8List? bytes = await _readKey(tx, peerId, CypherKeyType.identityDecision);
    if (bytes == null) {
      return null;
    }
    return IdentityChangeRecord.decode(bytes, peerId);
  }

  Future<void> _saveChange(SqliteWriteContext tx, IdentityChange change) async {
    final Uint8List bytes = IdentityChangeRecord.encode(change);
    await tx.execute('INSERT OR REPLACE INTO CypherKey (id, type, key) VALUES (?, ?, ?)', <Object?>[
      change.peerId,
      CypherKeyType.identityDecision.value,
      bytes,
    ]);
  }
}

// SQLite exceptions retain SQL parameters (including device addresses). Keep
// the numeric result code for recovery without exposing identifiers or rows.
Future<T> _withoutSqlDetails<T>(Future<T> Function() operation) async {
  try {
    return await operation();
  } on SqliteException catch (error) {
    throw SqliteException(error.extendedResultCode, 'Identity decision storage operation failed');
  }
}
