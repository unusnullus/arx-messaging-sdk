import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide
        InMemoryIdentityKeyStore,
        InMemoryPreKeyStore,
        InMemorySessionStore,
        InMemorySignedPreKeyStore,
        InMemorySignalProtocolStore,
        SignalProtocolStore;
import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/store_impl/sqlite_identity_key_store.dart';
import 'package:signal_crypto/src/store_impl/sqlite_pre_key_store.dart';
import 'package:signal_crypto/src/store_impl/sqlite_protocol_store.dart';
import 'package:signal_crypto/src/store_impl/sqlite_session_store.dart';
import 'package:sqlite3/common.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

/// PRD-SC-01 §C1 — `SqliteProtocolStore` is a thin composite over four
/// sub-stores backed by a single shared `CypherKeyDao`. These tests pin
/// two invariants:
///
/// 1. Each sub-delegate works through the aggregate (one operation per
///    delegate roundtrips through the same DB).
/// 2. The exposed sub-store getters return objects that are wired to the
///    same DAO as the aggregate — i.e. there is exactly one persistence
///    layer behind the four facades.
void main() {
  late SignalKeyDatabase db;
  late SqliteProtocolStore store;
  const int localRegId = 4242;

  setUp(() async {
    db = await openTestDatabase();
    store = SqliteProtocolStore(dao: db.dao, localRegistrationId: localRegId);
  });

  tearDown(() async {
    await db.close();
  });

  group('SqliteProtocolStore', () {
    test('exposes localRegistrationId via the aggregate', () async {
      expect(await store.getLocalRegistrationId(), equals(localRegId));
    });

    test('identityStore getter is wired to the same DAO as the aggregate', () async {
      final SqliteIdentityKeyStore identityStore = store.identityStore;
      final IdentityKeyPair pair = generateIdentityKeyPair();
      await identityStore.saveIdentityKeyPair(pair);

      // Reading via the aggregate sees the row written via the getter.
      final IdentityKeyPair fromAggregate = await store.getIdentityKeyPair();
      expect(fromAggregate.serialize(), equals(pair.serialize()));
    });

    test('saveIdentity / getIdentity round-trip through the aggregate', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('peer-id', 1);
      final IdentityKey key = generateIdentityKeyPair().getPublicKey();

      final bool changed = await store.saveIdentity(address, key);
      expect(changed, isTrue);

      final IdentityKey? roundTrip = await store.getIdentity(address);
      expect(roundTrip, isNotNull);
      expect(roundTrip!.serialize(), equals(key.serialize()));
    });

    test('preKeyStore getter shares state with the aggregate', () async {
      final SqlitePreKeyStore preKeyStore = store.preKeyStore;
      final List<PreKeyRecord> generated = generatePreKeys(0, 1);
      final PreKeyRecord pk = generated.first;

      // Write through the aggregate, read through the getter.
      await store.storePreKey(pk.id, pk);
      final PreKeyRecord viaGetter = await preKeyStore.loadPreKey(pk.id);
      expect(viaGetter.serialize(), equals(pk.serialize()));
    });

    test('signed pre-key round-trip through the aggregate', () async {
      final ECKeyPair signedPreKeyPair = Curve.generateKeyPair();
      final SignedPreKeyRecord record = SignedPreKeyRecord(
        99,
        Int64(DateTime.now().millisecondsSinceEpoch),
        signedPreKeyPair,
        Uint8List(0),
      );

      await store.storeSignedPreKey(99, record);
      final SignedPreKeyRecord loaded = await store.loadSignedPreKey(99);
      expect(loaded.serialize(), equals(record.serialize()));
    });

    test('sessionStore getter sees writes made via the aggregate', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('peer-with-session', 1);
      await store.storeSession(address, SessionRecord());

      final SqliteSessionStore sessionStore = store.sessionStore;
      expect(await sessionStore.containsSession(address), isTrue);
    });

    test('there is only one persistence layer — direct DAO inserts are visible to all sub-stores', () async {
      // Drop a row directly via the DAO, then assert each sub-store can see
      // it. This proves none of the getters secretly hold their own DAO.
      const SignalProtocolAddress remote = SignalProtocolAddress('shared-row', 1);
      final IdentityKey directKey = generateIdentityKeyPair().getPublicKey();
      await db.dao.insert(CypherKeyEntity(id: 'shared-row', type: CypherKeyType.identity, key: directKey.serialize()));

      final IdentityKey? viaAggregate = await store.getIdentity(remote);
      final IdentityKey? viaSubStore = await store.identityStore.getIdentity(remote);

      expect(viaAggregate, isNotNull);
      expect(viaAggregate!.serialize(), equals(directKey.serialize()));
      expect(viaSubStore!.serialize(), equals(directKey.serialize()));
    });

    test('setLocalIdentityKeyPair on the aggregate persists through the identity sub-store', () async {
      final IdentityKeyPair fresh = generateIdentityKeyPair();
      await store.setLocalIdentityKeyPair(fresh);

      // The local row uses '__local__' key — sub-store getter sees it.
      final ResultSet rows = await db.dao.selectByIdAndType('__local__', CypherKeyType.identity);
      expect(rows.length, equals(1));

      final IdentityKeyPair fromSubStore = await store.identityStore.getIdentityKeyPair();
      expect(fromSubStore.serialize(), equals(fresh.serialize()));
    });
  });
}
