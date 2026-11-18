import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'
    hide InMemorySenderKeyStore, InMemorySessionStore, InMemorySignalProtocolStore, SignalProtocolStore;
import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/store_impl/sqlite_sender_key_store.dart';
import 'package:signal_crypto/src/store_impl/sqlite_session_store.dart';
import 'package:sqlite3/common.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

void main() {
  const SignalProtocolAddress sender = SignalProtocolAddress('alice', 1);
  const SenderKeyName name = SenderKeyName('group-1', sender);

  late SignalKeyDatabase db;
  late SqliteSenderKeyStore store;

  setUp(() async {
    db = await openTestDatabase();
    store = SqliteSenderKeyStore(dao: db.dao);
  });

  tearDown(() async {
    await db.close();
  });

  group('SqliteSenderKeyStore', () {
    test('loadSenderKey returns a fresh empty record for an unknown name', () async {
      final SenderKeyRecord loaded = await store.loadSenderKey(name);

      expect(loaded.isEmpty, isTrue);
    });

    test('store and load a sender key record (round-trip)', () async {
      final SenderKeyRecord record = await buildPopulatedSenderKeyRecord(name);

      await store.storeSenderKey(name, record);
      final SenderKeyRecord loaded = await store.loadSenderKey(name);

      expect(loaded.serialize(), equals(record.serialize()));
      expect(loaded.isEmpty, isFalse);
    });

    test('containsSenderKey reflects stored state', () async {
      expect(await store.containsSenderKey(name), isFalse);

      await store.storeSenderKey(name, await buildPopulatedSenderKeyRecord(name));
      expect(await store.containsSenderKey(name), isTrue);
    });

    test('storeSenderKey replaces the existing record for the same name', () async {
      final SenderKeyRecord first = await buildPopulatedSenderKeyRecord(name);
      final SenderKeyRecord second = await buildPopulatedSenderKeyRecord(name);
      // Two independently generated records differ.
      expect(first.serialize(), isNot(equals(second.serialize())));

      await store.storeSenderKey(name, first);
      await store.storeSenderKey(name, second);

      final SenderKeyRecord loaded = await store.loadSenderKey(name);
      expect(loaded.serialize(), equals(second.serialize()));
      // Exactly one row remains for this name (INSERT OR REPLACE on id+type).
      final ResultSet rows = await db.dao.selectByType(CypherKeyType.senderKey);
      expect(rows.length, equals(1));
    });

    test('deleteSenderKey removes only the matching record', () async {
      const SenderKeyName other = SenderKeyName('group-2', sender);
      await store.storeSenderKey(name, await buildPopulatedSenderKeyRecord(name));
      await store.storeSenderKey(other, await buildPopulatedSenderKeyRecord(other));

      await store.deleteSenderKey(name);

      expect(await store.containsSenderKey(name), isFalse);
      expect(await store.containsSenderKey(other), isTrue);
    });

    test('records persist under the senderKey type and do not collide with sessions', () async {
      final SqliteSessionStore sessionStore = SqliteSessionStore(dao: db.dao);
      // A session keyed by the same raw string id as the sender key — different
      // CypherKeyType discriminator keeps them on separate rows.
      final String collidingId = name.serialize();

      await store.storeSenderKey(name, await buildPopulatedSenderKeyRecord(name));
      await sessionStore.storeSession(SignalProtocolAddress(collidingId, 1), SessionRecord());

      final ResultSet senderRows = await db.dao.selectByType(CypherKeyType.senderKey);
      expect(senderRows.length, equals(1));
      expect(senderRows.first['id'], equals(collidingId));

      // The session row is still independently retrievable.
      expect(await sessionStore.containsSession(SignalProtocolAddress(collidingId, 1)), isTrue);
      // Deleting the sender key leaves the session untouched.
      await store.deleteSenderKey(name);
      expect(await sessionStore.containsSession(SignalProtocolAddress(collidingId, 1)), isTrue);
    });
  });
}
