import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide
        InMemoryIdentityKeyStore,
        InMemoryPreKeyStore,
        InMemorySessionStore,
        InMemorySignedPreKeyStore,
        InMemorySignalProtocolStore,
        SignalProtocolStore;
import 'package:pipe_log/pipe_log.dart';

import '../persistence/cypher_key_dao.dart';
import '../persistence/cypher_key_entity.dart';
import 'package:sqlite3/common.dart';
import '../store/signal_protocol_store.dart';
import 'sqlite_identity_key_store.dart';
import 'sqlite_pre_key_store.dart';
import 'sqlite_session_store.dart';
import 'sqlite_signed_pre_key_store.dart';

/// SQLite-backed aggregate [SignalProtocolStore] that delegates to the four
/// individual SQLite store implementations.
class SqliteProtocolStore extends SignalProtocolStore implements TransactionalProtocolStore {
  final CypherKeyDao _dao;
  final SqliteIdentityKeyStore _identityKeyStore;
  final SqlitePreKeyStore _preKeyStore;
  final SqliteSignedPreKeyStore _signedPreKeyStore;
  final SqliteSessionStore _sessionStore;

  SqliteProtocolStore({
    required CypherKeyDao dao,
    required int localRegistrationId,
    LogFn? identityOnLog,
    LogFn? preKeyOnLog,
    LogFn? signedPreKeyOnLog,
    LogFn? sessionOnLog,
  }) : _dao = dao,
       _identityKeyStore = SqliteIdentityKeyStore(dao: dao, localRegistrationId: localRegistrationId, onLog: identityOnLog),
       _preKeyStore = SqlitePreKeyStore(dao: dao, onLog: preKeyOnLog),
       _signedPreKeyStore = SqliteSignedPreKeyStore(dao: dao, onLog: signedPreKeyOnLog),
       _sessionStore = SqliteSessionStore(dao: dao, onLog: sessionOnLog);

  /// Access to the underlying identity store for extra methods like
  /// [SqliteIdentityKeyStore.saveIdentityKeyPair].
  SqliteIdentityKeyStore get identityStore => _identityKeyStore;

  /// Access to the underlying pre-key store for extra methods like
  /// [SqlitePreKeyStore.getLastPreKeyId].
  SqlitePreKeyStore get preKeyStore => _preKeyStore;

  /// Access to the underlying session store for extra methods like
  /// [SqliteSessionStore.deleteAllKeysByContactId].
  SqliteSessionStore get sessionStore => _sessionStore;

  /// All four delegated stores use the DAO's transaction-scoped connection.
  /// Keeping this instance also preserves decorated store behavior.
  @override
  Future<T> runProtocolTransaction<T>(Future<T> Function() operation) => _dao.runTransaction(operation);

  // --- IdentityKeyStore ---

  @override
  Future<IdentityKeyPair> getIdentityKeyPair() => _identityKeyStore.getIdentityKeyPair();

  @override
  Future<int> getLocalRegistrationId() => _identityKeyStore.getLocalRegistrationId();

  @override
  Future<bool> saveIdentity(SignalProtocolAddress address, IdentityKey? identityKey) =>
      _identityKeyStore.saveIdentity(address, identityKey);

  @override
  Future<bool> isTrustedIdentity(SignalProtocolAddress address, IdentityKey? identityKey, Direction direction) =>
      _identityKeyStore.isTrustedIdentity(address, identityKey, direction);

  @override
  Future<IdentityKey?> getIdentity(SignalProtocolAddress address) => _identityKeyStore.getIdentity(address);

  @override
  Future<void> removeIdentity(SignalProtocolAddress address) => _identityKeyStore.removeIdentity(address);

  @override
  Future<void> setLocalIdentityKeyPair(IdentityKeyPair identityKeyPair) => _identityKeyStore.saveIdentityKeyPair(identityKeyPair);

  // --- PreKeyStore ---

  @override
  Future<PreKeyRecord> loadPreKey(int preKeyId) => _preKeyStore.loadPreKey(preKeyId);

  @override
  Future<void> storePreKey(int preKeyId, PreKeyRecord record) => _preKeyStore.storePreKey(preKeyId, record);

  @override
  Future<bool> containsPreKey(int preKeyId) => _preKeyStore.containsPreKey(preKeyId);

  @override
  Future<void> removePreKey(int preKeyId) => _preKeyStore.removePreKey(preKeyId);

  @override
  Future<int?> getLastPreKeyId() => _preKeyStore.getLastPreKeyId();

  @override
  Future<int> countPreKeys() => _preKeyStore.countPreKeys();

  // --- SignedPreKeyStore ---

  @override
  Future<SignedPreKeyRecord> loadSignedPreKey(int signedPreKeyId) => _signedPreKeyStore.loadSignedPreKey(signedPreKeyId);

  @override
  Future<List<SignedPreKeyRecord>> loadSignedPreKeys() => _signedPreKeyStore.loadSignedPreKeys();

  @override
  Future<void> storeSignedPreKey(int signedPreKeyId, SignedPreKeyRecord record) =>
      _signedPreKeyStore.storeSignedPreKey(signedPreKeyId, record);

  @override
  Future<bool> containsSignedPreKey(int signedPreKeyId) => _signedPreKeyStore.containsSignedPreKey(signedPreKeyId);

  @override
  Future<void> removeSignedPreKey(int signedPreKeyId) => _signedPreKeyStore.removeSignedPreKey(signedPreKeyId);

  // --- SessionStore ---

  @override
  Future<SessionRecord> loadSession(SignalProtocolAddress address) => _sessionStore.loadSession(address);

  @override
  Future<List<int>> getSubDeviceSessions(String name) => _sessionStore.getSubDeviceSessions(name);

  @override
  Future<void> storeSession(SignalProtocolAddress address, SessionRecord record) => _sessionStore.storeSession(address, record);

  @override
  Future<bool> containsSession(SignalProtocolAddress address) => _sessionStore.containsSession(address);

  @override
  Future<void> deleteSession(SignalProtocolAddress address) => _sessionStore.deleteSession(address);

  @override
  Future<void> deleteAllSessions(String name) => _sessionStore.deleteAllSessions(name);

  // --- AM-1809: raw session records (byte-exact) ---

  @override
  Future<Uint8List?> loadSessionBytes(SignalProtocolAddress address) async {
    final ResultSet rows = await _dao.selectByIdAndType(address.getName(), CypherKeyType.session);
    return rows.isEmpty ? null : rows.first['key'] as Uint8List;
  }

  @override
  Future<void> storeSessionBytes(SignalProtocolAddress address, Uint8List record) async {
    await _markRustEngine();
    await _dao.insert(CypherKeyEntity(id: address.getName(), type: CypherKeyType.session, key: record));
  }

  // --- AM-1809: Kyber prekeys ---

  @override
  Future<Uint8List?> loadKyberPreKey(int kyberPreKeyId) async {
    final String id = kyberPreKeyId.toString();
    for (final CypherKeyType type in const <CypherKeyType>[CypherKeyType.kyberPreKey, CypherKeyType.kyberLastResort]) {
      final ResultSet rows = await _dao.selectByIdAndType(id, type);
      if (rows.isNotEmpty) return rows.first['key'] as Uint8List;
    }
    return null;
  }

  @override
  Future<void> storeKyberPreKey(int kyberPreKeyId, Uint8List record, {required bool lastResort}) async {
    await _markRustEngine();
    await _dao.insert(
      CypherKeyEntity(
        id: kyberPreKeyId.toString(),
        type: lastResort ? CypherKeyType.kyberLastResort : CypherKeyType.kyberPreKey,
        key: record,
      ),
    );
  }

  @override
  Future<void> markKyberPreKeyUsed(int kyberPreKeyId) => _dao.deleteByIdAndType(kyberPreKeyId.toString(), CypherKeyType.kyberPreKey);

  @override
  Future<int> countKyberPreKeys() => _dao.countByType(CypherKeyType.kyberPreKey);

  @override
  Future<int?> getLastKyberPreKeyId() =>
      _dao.selectMaxNumericId(const <CypherKeyType>[CypherKeyType.kyberPreKey, CypherKeyType.kyberLastResort]);

  @override
  Future<List<int>> kyberLastResortPreKeyIds() async {
    final ResultSet rows = await _dao.selectByType(CypherKeyType.kyberLastResort);
    return <int>[for (final Row row in rows) int.parse(row['id'] as String)]..sort();
  }

  @override
  Future<void> removeKyberLastResortPreKey(int kyberPreKeyId) =>
      _dao.deleteByIdAndType(kyberPreKeyId.toString(), CypherKeyType.kyberLastResort);

  // --- AM-1809: pending signed-prekey rotation ---

  @override
  Future<Uint8List?> loadPendingKeyRotation() async {
    final ResultSet rows = await _dao.selectByIdAndType(kSignalKeyRotationMarkerId, CypherKeyType.keyRotation);
    return rows.isEmpty ? null : rows.first['key'] as Uint8List;
  }

  @override
  Future<void> storePendingKeyRotation(Uint8List? marker) async {
    if (marker == null) {
      await _dao.deleteByIdAndType(kSignalKeyRotationMarkerId, CypherKeyType.keyRotation);
    } else {
      await _dao.insert(CypherKeyEntity(id: kSignalKeyRotationMarkerId, type: CypherKeyType.keyRotation, key: marker));
    }
  }

  // --- AM-1809: engine marker ---

  bool _rustEngineMarked = false;

  /// Written with the first record the Rust engine stores, in the same
  /// transaction. Once per store instance; the row itself is written once.
  Future<void> _markRustEngine() async {
    if (_rustEngineMarked) return;
    await _dao.insertIfAbsent(
      CypherKeyEntity(id: kSignalEngineMarkerId, type: CypherKeyType.engineMarker, key: utf8.encode(kSignalEngineMarkerValue)),
    );
    _rustEngineMarked = true;
  }

  /// The engine marker, or null while only libsignal_protocol_dart has written
  /// to this database (every record is then still readable by Dart 0.7.4).
  Future<String?> engineMarker() async {
    final ResultSet rows = await _dao.selectByIdAndType(kSignalEngineMarkerId, CypherKeyType.engineMarker);
    return rows.isEmpty ? null : utf8.decode(rows.first['key'] as Uint8List);
  }
}
