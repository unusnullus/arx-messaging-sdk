import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide InMemorySessionStore, InMemorySignalProtocolStore, SignalProtocolStore;
import 'package:pipe_log/pipe_log.dart';
import 'package:sqlite3/common.dart';

import '../persistence/cypher_key_dao.dart';
import '../persistence/cypher_key_entity.dart';
import '../store/signal_session_store.dart';

/// SQLite-backed implementation of [SignalSessionStore].
class SqliteSessionStore extends SignalSessionStore {
  final CypherKeyDao _dao;
  final LogFn? _onLog;

  SqliteSessionStore({required CypherKeyDao dao, LogFn? onLog}) : _dao = dao, _onLog = onLog;

  @override
  Future<SessionRecord> loadSession(SignalProtocolAddress address) async {
    final ResultSet rows = await _dao.selectByIdAndType(_addressDbId(address), CypherKeyType.session);

    if (rows.isEmpty) {
      _onLog?.call(LogLevel.debug, 'SqliteSessionStore.loadSession: empty (new session) ${_tag(address)}');
      return SessionRecord();
    }

    final Uint8List bytes = rows.first['key'] as Uint8List;
    _onLog?.call(LogLevel.debug, 'SqliteSessionStore.loadSession: loaded ${_tag(address)} bytes=${bytes.length}');
    return SessionRecord.fromSerialized(bytes);
  }

  @override
  Future<List<int>> getSubDeviceSessions(String name) async => <int>[];

  @override
  Future<void> storeSession(SignalProtocolAddress address, SessionRecord record) async {
    final Uint8List serialized = record.serialize();
    _onLog?.call(LogLevel.debug, 'SqliteSessionStore.storeSession: ${_tag(address)} bytes=${serialized.length}');
    await _dao.insert(CypherKeyEntity(id: _addressDbId(address), type: CypherKeyType.session, key: serialized));
  }

  @override
  Future<bool> containsSession(SignalProtocolAddress address) async {
    final ResultSet rows = await _dao.selectByIdAndType(_addressDbId(address), CypherKeyType.session);
    return rows.isNotEmpty;
  }

  @override
  Future<void> deleteSession(SignalProtocolAddress address) async {
    _onLog?.call(LogLevel.info, 'SqliteSessionStore.deleteSession: ${_tag(address)}');
    await _dao.deleteByIdAndType(_addressDbId(address), CypherKeyType.session);
  }

  /// Deletes all key types (not just sessions) for the given address.
  Future<void> deleteAllKeysByContactId(SignalProtocolAddress address) async {
    _onLog?.call(LogLevel.info, 'SqliteSessionStore.deleteAllKeysByContactId: ${_tag(address)}');
    await _dao.deleteById(_addressDbId(address));
  }

  @override
  Future<void> deleteAllSessions(String name) async {
    // In the current single-device model (kSignalDeviceId = 1) every peer
    // has exactly one session. Deleting device-1 is therefore equivalent to
    // deleting all sessions for that peer.  If multi-device support is added
    // in the future, this method should iterate over all known device IDs.
    _onLog?.call(LogLevel.info, 'SqliteSessionStore.deleteAllSessions: name=$name');
    await deleteSession(SignalProtocolAddress(name, 1));
  }

  String _addressDbId(SignalProtocolAddress address) => address.getName();
  String _tag(SignalProtocolAddress address) => '${address.getName()}:${address.getDeviceId()}';
}
