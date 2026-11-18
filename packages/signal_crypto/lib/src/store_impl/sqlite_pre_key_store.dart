import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide InMemoryPreKeyStore, InMemorySignalProtocolStore, SignalProtocolStore;
import 'package:pipe_log/pipe_log.dart';
import 'package:sqlite3/common.dart';

import '../persistence/cypher_key_dao.dart';
import '../persistence/cypher_key_entity.dart';
import '../store/signal_pre_key_store.dart';

/// SQLite-backed implementation of [SignalPreKeyStore].
class SqlitePreKeyStore extends SignalPreKeyStore {
  final CypherKeyDao _dao;
  final LogFn? _onLog;

  SqlitePreKeyStore({required CypherKeyDao dao, LogFn? onLog}) : _dao = dao, _onLog = onLog;

  @override
  Future<PreKeyRecord> loadPreKey(int preKeyId) async {
    final ResultSet rows = await _dao.selectByIdAndType(preKeyId.toString(), CypherKeyType.preKey);

    if (rows.isEmpty) {
      _onLog?.call(LogLevel.warn, 'SqlitePreKeyStore.loadPreKey: NOT FOUND id=$preKeyId');
      throw InvalidKeyIdException('PreKey not found, id: $preKeyId');
    }

    _onLog?.call(LogLevel.debug, 'SqlitePreKeyStore.loadPreKey: id=$preKeyId');
    return PreKeyRecord.fromBuffer(rows.first['key'] as Uint8List);
  }

  @override
  Future<void> storePreKey(int preKeyId, PreKeyRecord record) async {
    _onLog?.call(LogLevel.debug, 'SqlitePreKeyStore.storePreKey: id=$preKeyId');
    await _dao.insert(CypherKeyEntity(id: preKeyId.toString(), type: CypherKeyType.preKey, key: record.serialize()));
  }

  @override
  Future<bool> containsPreKey(int preKeyId) async {
    final ResultSet rows = await _dao.selectByIdAndType(preKeyId.toString(), CypherKeyType.preKey);
    return rows.isNotEmpty;
  }

  @override
  Future<void> removePreKey(int preKeyId) async {
    _onLog?.call(LogLevel.info, 'SqlitePreKeyStore.removePreKey: id=$preKeyId (consumed by peer)');
    await _dao.deleteByIdAndType(preKeyId.toString(), CypherKeyType.preKey);
  }

  /// Returns the highest stored pre-key ID, or `null` if none exist.
  Future<int?> getLastPreKeyId() async {
    final Row row = await _dao.selectLastPreKeyId();
    final Object? value = row['id'];
    if (value == null) {
      return null;
    }
    return value as int;
  }

  @override
  Future<int> countPreKeys() => _dao.countPreKeys();
}
