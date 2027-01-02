// A restart of an unanswered session on the SQLite store: it is written as a whole or not at all.
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/src/codec/internal_session_manager.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

const SignalProtocolAddress _alice = SignalProtocolAddress('alice', kSignalDeviceId);
const SignalProtocolAddress _bob = SignalProtocolAddress('bob', kSignalDeviceId);

class _Device {
  _Device(this.db, this.store, this.registration, this.batch);

  final SignalKeyDatabase db;
  final SqliteProtocolStore store;
  final RegistrationKeyPayload registration;
  final PreKeyBatchPayload batch;

  static Future<_Device> create() async {
    final SignalKeyDatabase db = await openTestDatabase();
    addTearDown(db.close);
    final SqliteProtocolStore store = SqliteProtocolStore(dao: db.dao, localRegistrationId: 7);
    final SignalCryptoKeyManager keys = SignalCryptoKeyManager(
      keyGenerator: SignalKeyGenerator(),
      protocolStore: store,
      kyberEnabled: () => true,
    );
    final RegistrationKeyPayload registration = await keys.generateRegistrationKeys();
    await keys.commitRegistrationKeys(registration, 'self');
    final PreKeyBatchPayload batch = await keys.generatePreKeyBatch(count: 100);
    await keys.commitPreKeyBatch(batch);
    return _Device(db, store, registration, batch);
  }

  Future<Uint8List> seal(int n, SignalProtocolAddress to) =>
      SignalEncryptionService(protocolStore: store).encryptBytes(Uint8List.fromList(<int>[n]), to);

  Future<List<int>> open(Uint8List message, SignalProtocolAddress from) async =>
      (await SignalDecryptionService(protocolStore: store).decryptBytes(message, from)).bytes;

  Future<List<String>> tables() async => <String>[
    for (final Map<String, dynamic> row in await db.connection.getAll(
      "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
    ))
      row['name'] as String,
  ];

  /// Everything stored, table by table.
  Future<Map<String, String>> contents(List<String> tables) async => <String, String>{
    for (final String table in tables) table: '${await db.connection.getAll('SELECT * FROM "$table"')}',
  };
}

/// Serves another one-time prekey of [device] on each call.
class _Keys implements PreKeyProvider {
  _Keys(this.device);

  final _Device device;
  int served = 0;

  /// Runs while the keys are on their way.
  Future<void> Function()? meanwhile;

  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    final int n = served++;
    await meanwhile?.call();
    return RemotePreKeyData(
      publicIdentityKey: device.registration.publicIdentityKey,
      publicSignedPreKey: device.registration.publicSignedPreKey,
      signedPreKeySignature: device.registration.signedPreKeySignature,
      signedPreKeyId: device.registration.signedPreKeyId,
      publicOneTimePreKey: device.batch.preKeys[n].publicKey,
      oneTimePreKeyId: device.batch.preKeys[n].id,
      kyberPreKeyId: device.batch.kyberPreKeys[n].id,
      publicKyberPreKey: device.batch.kyberPreKeys[n].publicKey,
      kyberPreKeySignature: device.batch.kyberPreKeys[n].signature,
    );
  }
}

void main() {
  setUpAll(ensureSignalRustLoaded);

  test('a restart that fails at any of its writes leaves everything as it was, and the next one works', () async {
    final _Device alice = await _Device.create();
    final _Device bob = await _Device.create();
    final _Keys keys = _Keys(bob);
    final InternalSessionManager sessions = InternalSessionManager(
      sessionService: SignalSessionService(protocolStore: alice.store),
      preKeyProvider: keys,
      bundleBuilder: PreKeyBundleBuilder(),
      addressParser: SignalAddressParser(),
      eventSink: SignalCryptoEventStreamImpl(),
    );
    await sessions.ensureSession('bob');

    // Counts the writes of a restart and refuses the one asked for.
    final List<String> tables = await alice.tables();
    Future<void> run(String sql) => alice.db.connection.execute(sql);
    await run('CREATE TABLE Writes (n INTEGER, refuse INTEGER)');
    await run('INSERT INTO Writes VALUES (0, 0)');
    for (final String table in tables) {
      for (final String write in <String>['INSERT', 'UPDATE', 'DELETE']) {
        await run(
          'CREATE TRIGGER refuse_${write}_$table BEFORE $write ON "$table" BEGIN '
          'UPDATE Writes SET n = n + 1; '
          "SELECT RAISE(ABORT, 'refused') FROM Writes WHERE n = refuse; END",
        );
      }
    }

    int n = 0;
    int refuse = 1;
    for (bool worked = false; !worked; refuse++) {
      await run('UPDATE Writes SET n = 0, refuse = $refuse');
      final Map<String, String> before = await alice.contents(tables);
      final Uint8List? old = await alice.store.loadSessionBytes(_bob);
      try {
        await sessions.restartUnansweredSession('bob');
        worked = true;
      } on SessionNotEstablished {
        expect(await alice.contents(tables), before, reason: 'write $refuse');
      }
      await run('UPDATE Writes SET n = 0, refuse = 0');
      expect(await alice.store.loadSessionBytes(_bob), worked ? isNot(old) : old);
      // Whichever session is there, the peer reads what is written on it.
      expect(await bob.open(await alice.seal(++n, _bob), _alice), <int>[n]);
    }
    expect(refuse, greaterThan(2), reason: 'at least one write was refused');

    // Answered while the keys are fetched: nothing is written.
    late Map<String, String> answered;
    keys.meanwhile = () async {
      await alice.open(await bob.seal(1, _alice), _bob);
      answered = await alice.contents(tables);
    };
    await sessions.restartUnansweredSession('bob');
    expect(await alice.contents(tables), answered);
  });
}
