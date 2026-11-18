import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide InMemorySessionStore, InMemorySignalProtocolStore, SignalProtocolStore;
import 'package:signal_crypto/src/persistence/cypher_key_dao.dart';
import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/store_impl/sqlite_session_store.dart';
import 'package:sqlite3/common.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

void main() {
  late SignalKeyDatabase db;
  late SqliteSessionStore store;

  setUp(() async {
    db = await openTestDatabase();
    store = SqliteSessionStore(dao: db.dao);
  });

  tearDown(() async {
    await db.close();
  });

  group('SqliteSessionStore', () {
    test('loadSession returns empty record for unknown address', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('unknown', 1);
      final SessionRecord record = await store.loadSession(address);

      // A fresh SessionRecord has no current session state
      expect(record.serialize(), isNotEmpty);
    });

    test('store and load session', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);
      final SessionRecord original = SessionRecord();

      await store.storeSession(address, original);
      final SessionRecord loaded = await store.loadSession(address);

      expect(loaded.serialize(), equals(original.serialize()));
    });

    test('containsSession returns correct values', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('bob', 1);
      expect(await store.containsSession(address), isFalse);

      await store.storeSession(address, SessionRecord());
      expect(await store.containsSession(address), isTrue);
    });

    test('deleteSession removes the record', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('carol', 1);
      await store.storeSession(address, SessionRecord());

      await store.deleteSession(address);
      expect(await store.containsSession(address), isFalse);
    });

    test('getSubDeviceSessions returns empty list', () async {
      expect(await store.getSubDeviceSessions('test'), isEmpty);
    });

    // PRD-SC-01 §C4 — pin the documented single-device-model contract:
    // even after seeding multiple device-id session rows for the same
    // peer, `getSubDeviceSessions` returns an empty list. This is the
    // intentional behaviour today; if multi-device support is added in
    // the future, this test is the canary that calls out the change.
    test('getSubDeviceSessions returns empty even when multiple device-id rows exist for the same peer', () async {
      const SignalProtocolAddress device1 = SignalProtocolAddress('alice', 1);
      const SignalProtocolAddress device2 = SignalProtocolAddress('alice', 2);
      const SignalProtocolAddress device3 = SignalProtocolAddress('alice', 3);

      // Seed sessions for three different device ids — note that the
      // SQLite store keys rows by name only, so storing three sessions
      // keyed by the same name overwrites into one row in the current
      // schema. Either way, sub-device discovery is intentionally empty.
      await store.storeSession(device1, SessionRecord());
      await store.storeSession(device2, SessionRecord());
      await store.storeSession(device3, SessionRecord());

      final List<int> result = await store.getSubDeviceSessions('alice');
      expect(result, isEmpty);
    });

    // PRD-SC-01 §A4 — pin the actual behaviour of `deleteAllKeysByContactId`.
    // Despite the docstring's "all key types" wording, the DAO call deletes
    // by row id only, and pre-key / signed-pre-key rows are keyed by
    // numeric id (e.g. '42') rather than contact name (e.g. 'bob') — so
    // they are NOT collateral-deleted by a contact-id wipe. Locking this
    // behaviour today protects against future refactors that try to
    // "broaden" the delete and accidentally drop healthy pre-key material
    // for unrelated peers.
    group('deleteAllKeysByContactId', () {
      test('removes IDENTITY + SESSION rows for the contact and preserves pre-keys + unrelated peers', () async {
        const SignalProtocolAddress bobAddress = SignalProtocolAddress('bob', 1);
        const SignalProtocolAddress carolAddress = SignalProtocolAddress('carol', 1);
        final CypherKeyDao dao = db.dao;
        final Uint8List dummyKey = Uint8List.fromList(<int>[1, 2, 3]);

        // Bob's contact-keyed rows.
        await dao.insert(CypherKeyEntity(id: 'bob', type: CypherKeyType.identity, key: dummyKey));
        await store.storeSession(bobAddress, SessionRecord());

        // Numeric-id pre-key rows (local to the user — NOT keyed by contact name).
        await dao.insert(CypherKeyEntity(id: '42', type: CypherKeyType.preKey, key: dummyKey));
        await dao.insert(CypherKeyEntity(id: '1', type: CypherKeyType.signedPreKey, key: dummyKey));

        // Carol — an unrelated contact whose rows must not be touched.
        await dao.insert(CypherKeyEntity(id: 'carol', type: CypherKeyType.identity, key: dummyKey));
        await store.storeSession(carolAddress, SessionRecord());

        await store.deleteAllKeysByContactId(bobAddress);

        // Bob's contact-keyed rows are gone.
        expect((await dao.selectByIdAndType('bob', CypherKeyType.identity)).isEmpty, isTrue);
        expect(await store.containsSession(bobAddress), isFalse);

        // Pre-keys and signed pre-keys are preserved (numeric-id-keyed,
        // not contact-id-keyed — the DAO `deleteById('bob')` does not
        // match these rows).
        final ResultSet preKeyRow = await dao.selectByIdAndType('42', CypherKeyType.preKey);
        expect(preKeyRow.length, equals(1));
        final ResultSet signedPreKeyRow = await dao.selectByIdAndType('1', CypherKeyType.signedPreKey);
        expect(signedPreKeyRow.length, equals(1));

        // Carol's rows are untouched.
        expect((await dao.selectByIdAndType('carol', CypherKeyType.identity)).length, equals(1));
        expect(await store.containsSession(carolAddress), isTrue);
      });

      test('is a no-op when the contact has no rows', () async {
        const SignalProtocolAddress ghost = SignalProtocolAddress('ghost', 1);
        await store.deleteAllKeysByContactId(ghost);

        // No rows existed; nothing to assert beyond "did not throw".
        expect(await store.containsSession(ghost), isFalse);
      });
    });
  });
}
