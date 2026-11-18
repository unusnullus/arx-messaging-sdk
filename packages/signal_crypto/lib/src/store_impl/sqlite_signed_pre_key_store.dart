import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide InMemorySignedPreKeyStore, InMemorySignalProtocolStore, SignalProtocolStore;
import 'package:pipe_log/pipe_log.dart';
import 'package:sqlite3/common.dart';

import '../persistence/cypher_key_dao.dart';
import '../persistence/cypher_key_entity.dart';
import '../store/signal_signed_pre_key_store.dart';

/// SQLite-backed implementation of [SignalSignedPreKeyStore].
class SqliteSignedPreKeyStore extends SignalSignedPreKeyStore {
  final CypherKeyDao _dao;
  final LogFn? _onLog;

  SqliteSignedPreKeyStore({required CypherKeyDao dao, LogFn? onLog}) : _dao = dao, _onLog = onLog;

  @override
  Future<SignedPreKeyRecord> loadSignedPreKey(int signedPreKeyId) async {
    final ResultSet rows = await _dao.selectByIdAndType(signedPreKeyId.toString(), CypherKeyType.signedPreKey);

    if (rows.isEmpty) {
      _onLog?.call(LogLevel.warn, 'SqliteSignedPreKeyStore.loadSignedPreKey: NOT FOUND id=$signedPreKeyId');
      throw InvalidKeyIdException('No SignedPreKeyRecord for id: $signedPreKeyId');
    }

    _onLog?.call(LogLevel.debug, 'SqliteSignedPreKeyStore.loadSignedPreKey: id=$signedPreKeyId');
    return SignedPreKeyRecord.fromSerialized(rows.first['key'] as Uint8List);
  }

  @override
  Future<List<SignedPreKeyRecord>> loadSignedPreKeys() async {
    final ResultSet rows = await _dao.selectByType(CypherKeyType.signedPreKey);
    _onLog?.call(LogLevel.debug, 'SqliteSignedPreKeyStore.loadSignedPreKeys: count=${rows.length}');
    return rows.map((Row row) => SignedPreKeyRecord.fromSerialized(row['key'] as Uint8List)).toList();
  }

  @override
  Future<void> storeSignedPreKey(int signedPreKeyId, SignedPreKeyRecord record) async {
    _onLog?.call(LogLevel.info, 'SqliteSignedPreKeyStore.storeSignedPreKey: id=$signedPreKeyId');
    await _dao.insert(CypherKeyEntity(id: signedPreKeyId.toString(), type: CypherKeyType.signedPreKey, key: record.serialize()));
  }

  @override
  Future<bool> containsSignedPreKey(int signedPreKeyId) async {
    final ResultSet rows = await _dao.selectByIdAndType(signedPreKeyId.toString(), CypherKeyType.signedPreKey);
    return rows.isNotEmpty;
  }

  @override
  Future<void> removeSignedPreKey(int signedPreKeyId) async {
    _onLog?.call(LogLevel.info, 'SqliteSignedPreKeyStore.removeSignedPreKey: id=$signedPreKeyId');
    await _dao.deleteByIdAndType(signedPreKeyId.toString(), CypherKeyType.signedPreKey);
  }
}
