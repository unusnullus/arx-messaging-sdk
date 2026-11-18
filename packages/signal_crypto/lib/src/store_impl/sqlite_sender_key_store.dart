import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySenderKeyStore;
import 'package:pipe_log/pipe_log.dart';
import 'package:sqlite3/common.dart';

import '../persistence/cypher_key_dao.dart';
import '../persistence/cypher_key_entity.dart';
import '../store/signal_sender_key_store.dart';

/// SQLite-backed implementation of [SignalSenderKeyStore].
///
/// Persists each sender-key record in the shared `CypherKey` table under
/// [CypherKeyType.senderKey], keyed by [SenderKeyName.serialize] (which encodes
/// the group id together with the sender's address and device id). Reusing the
/// CypherKey table keeps all Signal Protocol key material in the package's
/// self-contained database — no app-DB dependency, no schema migration.
class SqliteSenderKeyStore extends SignalSenderKeyStore {
  final CypherKeyDao _dao;
  final LogFn? _onLog;

  SqliteSenderKeyStore({required CypherKeyDao dao, LogFn? onLog}) : _dao = dao, _onLog = onLog;

  @override
  Future<SenderKeyRecord> loadSenderKey(SenderKeyName senderKeyName) async {
    final ResultSet rows = await _dao.selectByIdAndType(_dbId(senderKeyName), CypherKeyType.senderKey);

    if (rows.isEmpty) {
      _onLog?.call(LogLevel.debug, 'SqliteSenderKeyStore.loadSenderKey: empty (new sender key) ${_dbId(senderKeyName)}');
      return SenderKeyRecord();
    }

    final Uint8List bytes = rows.first['key'] as Uint8List;
    _onLog?.call(LogLevel.debug, 'SqliteSenderKeyStore.loadSenderKey: loaded ${_dbId(senderKeyName)} bytes=${bytes.length}');
    return SenderKeyRecord.fromSerialized(bytes);
  }

  @override
  Future<void> storeSenderKey(SenderKeyName senderKeyName, SenderKeyRecord record) async {
    final Uint8List serialized = record.serialize();
    _onLog?.call(LogLevel.debug, 'SqliteSenderKeyStore.storeSenderKey: ${_dbId(senderKeyName)} bytes=${serialized.length}');
    await _dao.insert(CypherKeyEntity(id: _dbId(senderKeyName), type: CypherKeyType.senderKey, key: serialized));
  }

  @override
  Future<bool> containsSenderKey(SenderKeyName senderKeyName) async {
    final ResultSet rows = await _dao.selectByIdAndType(_dbId(senderKeyName), CypherKeyType.senderKey);
    return rows.isNotEmpty;
  }

  @override
  Future<void> deleteSenderKey(SenderKeyName senderKeyName) async {
    _onLog?.call(LogLevel.info, 'SqliteSenderKeyStore.deleteSenderKey: ${_dbId(senderKeyName)}');
    await _dao.deleteByIdAndType(_dbId(senderKeyName), CypherKeyType.senderKey);
  }

  String _dbId(SenderKeyName senderKeyName) => senderKeyName.serialize();
}
