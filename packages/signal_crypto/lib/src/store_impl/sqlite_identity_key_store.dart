import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide InMemoryIdentityKeyStore, InMemorySignalProtocolStore, SignalProtocolStore;
import 'package:pipe_log/pipe_log.dart';
import 'package:sqlite3/common.dart';

import '../persistence/cypher_key_dao.dart';
import '../persistence/cypher_key_entity.dart';
import '../store/signal_identity_key_store.dart';

/// Fixed well-known DB row id for the local identity key pair.
///
/// Using a constant avoids coupling the persisted row to the Signal integer
/// registration-id (which may be unknown at store construction time, e.g.
/// before the user profile is created on first install).
const String _localIdentityRowId = '__local__';

/// SQLite-backed implementation of [SignalIdentityKeyStore].
///
/// Persists identity keys in the package's own CypherKey table.
/// The [localRegistrationId] (an integer required by Signal Protocol) is
/// supplied at construction by the app layer and returned from
/// [getLocalRegistrationId] for protocol use only; it is NOT used as the
/// DB row key for the local identity pair (that uses [_localIdentityRowId]).
class SqliteIdentityKeyStore extends SignalIdentityKeyStore {
  final CypherKeyDao _dao;
  final int _localRegistrationId;
  final LogFn? _onLog;

  SqliteIdentityKeyStore({required CypherKeyDao dao, required int localRegistrationId, LogFn? onLog})
    : _dao = dao,
      _localRegistrationId = localRegistrationId,
      _onLog = onLog;

  /// Persists the local identity key pair under the well-known [_localIdentityRowId].
  Future<void> saveIdentityKeyPair(IdentityKeyPair identityKeyPair) async {
    _onLog?.call(
      LogLevel.info,
      'SqliteIdentityKeyStore.saveIdentityKeyPair: persisting local identity localRegistrationId=$_localRegistrationId',
    );
    await _dao.insert(CypherKeyEntity(id: _localIdentityRowId, type: CypherKeyType.identity, key: identityKeyPair.serialize()));
  }

  @override
  Future<IdentityKeyPair> getIdentityKeyPair() async {
    final ResultSet rows = await _dao.selectByIdAndType(_localIdentityRowId, CypherKeyType.identity);

    if (rows.isEmpty) {
      _onLog?.call(LogLevel.error, 'SqliteIdentityKeyStore.getIdentityKeyPair: local identity NOT FOUND');
      throw Exception('Local identity key pair not found');
    }

    return IdentityKeyPair.fromSerialized(rows.first['key'] as Uint8List);
  }

  @override
  Future<int> getLocalRegistrationId() async => _localRegistrationId;

  @override
  Future<bool> saveIdentity(SignalProtocolAddress address, IdentityKey? identityKey) async {
    if (identityKey == null) {
      _onLog?.call(LogLevel.debug, 'SqliteIdentityKeyStore.saveIdentity: null key for ${_tag(address)} — skipping');
      return false;
    }

    final IdentityKey? existing = await getIdentity(address);
    if (existing == identityKey) {
      _onLog?.call(LogLevel.debug, 'SqliteIdentityKeyStore.saveIdentity: identity unchanged for ${_tag(address)}');
      return false;
    }

    _onLog?.call(
      LogLevel.info,
      'SqliteIdentityKeyStore.saveIdentity: identity ${existing == null ? 'TRUSTED ON FIRST USE' : 'CHANGED'} for ${_tag(address)}',
    );
    await _dao.insert(CypherKeyEntity(id: _addressDbId(address), type: CypherKeyType.identity, key: identityKey.serialize()));

    return true;
  }

  @override
  Future<IdentityKey?> getIdentity(SignalProtocolAddress address) async {
    final ResultSet rows = await _dao.selectByIdAndType(_addressDbId(address), CypherKeyType.identity);

    if (rows.isEmpty) {
      return null;
    }

    return IdentityKey.fromBytes(rows.first['key'] as Uint8List, 0);
  }

  @override
  Future<bool> isTrustedIdentity(SignalProtocolAddress address, IdentityKey? identityKey, Direction direction) async {
    if (identityKey == null) {
      _onLog?.call(LogLevel.debug, 'SqliteIdentityKeyStore.isTrustedIdentity: null key for ${_tag(address)} — not trusted');
      return false;
    }

    final IdentityKey? trusted = await getIdentity(address);
    if (trusted == null) {
      _onLog?.call(LogLevel.debug, 'SqliteIdentityKeyStore.isTrustedIdentity: TOFU ${_tag(address)} direction=$direction');
      return true;
    }

    final bool ok = trusted == identityKey;
    if (!ok) {
      _onLog?.call(LogLevel.warn, 'SqliteIdentityKeyStore.isTrustedIdentity: MISMATCH ${_tag(address)} direction=$direction');
    }
    return ok;
  }

  @override
  Future<void> removeIdentity(SignalProtocolAddress address) async {
    _onLog?.call(LogLevel.info, 'SqliteIdentityKeyStore.removeIdentity: deleting identity for ${_tag(address)}');
    await _dao.deleteByIdAndType(_addressDbId(address), CypherKeyType.identity);
  }

  String _addressDbId(SignalProtocolAddress address) => address.getName();
  String _tag(SignalProtocolAddress address) => '${address.getName()}:${address.getDeviceId()}';
}
