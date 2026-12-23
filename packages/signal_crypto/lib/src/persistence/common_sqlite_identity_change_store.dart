import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:signal_crypto/signal_types.dart';
import 'package:signal_crypto/src/facade/identity_change_decisions.dart';
import 'package:signal_crypto/src/facade/models/identity_change.dart';
import 'package:signal_crypto/src/persistence/common_sqlite_operation_queue.dart';
import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:signal_crypto/src/persistence/identity_change_record.dart';
import 'package:signal_crypto/src/protocol/session_crypto_mutex.dart';
import 'package:sqlite3/common.dart';

/// Identity decisions over browser-safe SQLite, using the native record format.
///
/// Supply the account's existing CypherKey database and a durability barrier
/// (ARX Web uses WebStorage.flush). SQL transactions contain no asynchronous
/// work. Success is reported only after the barrier completes; a failed barrier
/// permanently disables this instance because persistence is then uncertain.
/// The host must also stop protocol traffic, as WebStorage's fail-stop does.
///
/// Public operations acquire the non-reentrant, isolate-local peer mutex. Do
/// not call them inside a cipher operation or a database queue callback. All
/// stores on this connection share a queue through their barriers, including
/// reads for other peers. Other isolates/raw stores remain
/// outside this boundary. This storage prerequisite does not activate approval
/// or change automatic trust policy (AM-3192).
class CommonSqliteIdentityChangeStore implements IdentityChangeDecisions {
  CommonSqliteIdentityChangeStore(this._db, {required Future<void> Function() afterWrite})
    : _afterWrite = afterWrite,
      _operations = CommonSqliteOperationQueue.forDatabase(_db);

  final CommonDatabase _db;
  final CommonSqliteOperationQueue _operations;
  final Future<void> Function() _afterWrite;
  final Random _random = Random.secure();
  bool _failed = false;

  /// Retains the trusted pin/session; duplicates retain rejection and revision.
  /// First-use identities are deliberately outside this replacement-key API.
  @override
  Future<IdentityChange?> observe(String peerId, IdentityKey candidate) {
    IdentityChangeRecord.validatePeerId(peerId);
    final Uint8List bytes = IdentityChangeRecord.validatePublicKey(Uint8List.fromList(candidate.serialize()));
    return _mutate(peerId, () {
      final Uint8List local = _localIdentity();
      final Uint8List? trusted = _readKey(peerId, CypherKeyType.identity);
      if (trusted == null) {
        throw StateError('An established peer identity is required');
      }
      IdentityChangeRecord.validatePublicKey(trusted);
      final IdentityChange? previous = _readChange(peerId);
      if (IdentityChangeRecord.sameBytes(trusted, bytes)) {
        return null;
      }
      if (previous != null &&
          IdentityChangeRecord.sameBytes(previous.localIdentityKey, local) &&
          IdentityChangeRecord.sameBytes(previous.trustedIdentityKey, trusted) &&
          IdentityChangeRecord.sameBytes(previous.candidateIdentityKey, bytes)) {
        return previous;
      }
      final IdentityChange change = IdentityChange(
        peerId: peerId,
        revision: base64Url.encode(List<int>.generate(32, (_) => _random.nextInt(256))),
        status: IdentityChangeStatus.pending,
        localIdentityKey: local,
        trustedIdentityKey: trusted,
        candidateIdentityKey: bytes,
      );
      _saveChange(change);
      return change;
    });
  }

  /// Returns rejected/stale decisions too; neither is permission to trust TOFU.
  /// Waits for any participating mutation and its durability barrier.
  @override
  Future<IdentityChange?> get(String peerId) {
    IdentityChangeRecord.validatePeerId(peerId);
    return _withPeer(
      peerId,
      () => _operations.run(() {
        _checkAvailable();
        return _withoutSqlDetails(() => _readChange(peerId));
      }),
    );
  }

  /// Accepts only the exact displayed snapshot, atomically invalidating its
  /// session. A stale snapshot returns false without changing trust.
  @override
  Future<bool> accept(IdentityChange expected) => _decide(expected, accept: true);

  /// Retains the old pin/session and persists rejection across redelivery.
  @override
  Future<bool> reject(IdentityChange expected) => _decide(expected, accept: false);

  Future<bool> _decide(IdentityChange expected, {required bool accept}) {
    IdentityChangeRecord.validatePeerId(expected.peerId);
    return _mutate(expected.peerId, () {
      final IdentityChange? current = _readChange(expected.peerId);
      if (current == null || !IdentityChangeRecord.sameSnapshot(current, expected)) {
        return false;
      }
      final Uint8List local = _localIdentity();
      final Uint8List? trusted = _readKey(current.peerId, CypherKeyType.identity);
      if (!IdentityChangeRecord.sameBytes(local, current.localIdentityKey) ||
          trusted == null ||
          !IdentityChangeRecord.sameBytes(trusted, current.trustedIdentityKey)) {
        return false;
      }
      if (accept) {
        _db.execute('UPDATE CypherKey SET key = ? WHERE id = ? AND type = ?', <Object?>[
          current.candidateIdentityKey,
          current.peerId,
          CypherKeyType.identity.value,
        ]);
        _db.execute('DELETE FROM CypherKey WHERE id = ? AND type IN (?, ?)', <Object?>[
          current.peerId,
          CypherKeyType.session.value,
          CypherKeyType.identityDecision.value,
        ]);
      } else {
        _saveChange(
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
    });
  }

  Future<T> _mutate<T>(String peerId, T Function() action) => _withPeer(
    peerId,
    () => _operations.run(() async {
      _checkAvailable();
      final T result = _withoutSqlDetails(() {
        _db.execute('BEGIN IMMEDIATE');
        try {
          final T value = action();
          _db.execute('COMMIT');
          return value;
        } catch (_) {
          _db.execute('ROLLBACK');
          rethrow;
        }
      });
      try {
        // Also flush a no-op: never report an idempotent approval/rejection on
        // a store whose host has already lost persistence elsewhere.
        await _afterWrite();
      } catch (_) {
        _failed = true;
        throw const IdentityChangePersistenceException();
      }
      _checkAvailable();
      return result;
    }),
  );

  Future<T> _withPeer<T>(String peerId, Future<T> Function() operation) {
    sessionCryptoMutex.checkNotInGuardedOperation();
    _operations.checkNotInOperation();
    return sessionCryptoMutex.run(peerId, operation);
  }

  void _checkAvailable() {
    if (_failed) {
      throw const IdentityChangePersistenceException();
    }
  }

  Uint8List _localIdentity() {
    final Uint8List? pair = _readKey('__local__', CypherKeyType.identity);
    if (pair == null) {
      throw StateError('A local identity is required');
    }
    return IdentityChangeRecord.localIdentity(pair);
  }

  Uint8List? _readKey(String id, CypherKeyType type) {
    final ResultSet rows = _db.select('SELECT key FROM CypherKey WHERE id = ? AND type = ?', <Object?>[id, type.value]);
    if (rows.isEmpty) {
      return null;
    }
    final Object? bytes = rows.single['key'];
    if (bytes is! Uint8List) {
      throw const FormatException('Invalid key record');
    }
    return bytes;
  }

  IdentityChange? _readChange(String peerId) {
    final Uint8List? bytes = _readKey(peerId, CypherKeyType.identityDecision);
    return bytes == null ? null : IdentityChangeRecord.decode(bytes, peerId);
  }

  void _saveChange(IdentityChange change) {
    _db.execute('INSERT OR REPLACE INTO CypherKey (id, type, key) VALUES (?, ?, ?)', <Object?>[
      change.peerId,
      CypherKeyType.identityDecision.value,
      IdentityChangeRecord.encode(change),
    ]);
  }
}

/// A fixed diagnostic: never exposes keys, peer IDs or backend error messages.
class IdentityChangePersistenceException implements Exception {
  const IdentityChangePersistenceException();

  @override
  String toString() => 'Identity decision persistence failed; reopen storage';
}

T _withoutSqlDetails<T>(T Function() operation) {
  try {
    return operation();
  } on SqliteException catch (error) {
    throw SqliteException(error.extendedResultCode, 'Identity decision storage operation failed');
  }
}
