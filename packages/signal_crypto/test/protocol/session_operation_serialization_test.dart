import 'dart:async';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_messaging.dart' show PreKeyProvider, RemotePreKeyData, SignalCodec;
import 'package:signal_crypto/testing.dart';
import 'package:sqlite3/common.dart' show SqliteException;
import 'package:sqlite_async/sqlite_async.dart' show SqliteWriteContext;
import 'package:test/test.dart';

import '../support/fake_identity_verifier.dart';
import 'signal_test_helper.dart';

void main() {
  setUpAll(ensureSignalRustLoaded);
  late Directory directory;
  late SignalKeyDatabase db;
  late _PausedStore store;
  late SignalSessionPair pair;
  late SignalSessionService sessions;

  setUp(() async {
    directory = await Directory.systemTemp.createTemp('session-operation-locks-');
    db = await SignalKeyDatabase.open('${directory.path}/keys.db');
    pair = await createSessionPair();
    store = _PausedStore(dao: db.dao, localRegistrationId: await pair.aliceStore.getLocalRegistrationId());
    await store.setLocalIdentityKeyPair(await pair.aliceStore.getIdentityKeyPair());
    await store.saveIdentity(pair.bobAddress, (await pair.bobStore.getIdentityKeyPair()).getPublicKey());
    await store.storeSession(pair.bobAddress, await pair.aliceStore.loadSession(pair.bobAddress));
    sessions = SignalSessionService(protocolStore: store);
  });

  tearDown(() async {
    await db.close();
    await directory.delete(recursive: true);
  });

  for (final String mutation in <String>['approve', 'reset', 'deleteAllSessions']) {
    test('another isolate cannot $mutation over a paused native cipher transaction', () async {
      final IdentityChange pending = (await db.identityChanges.observe(
        pair.bobAddress.getName(),
        generateIdentityKeyPair().getPublicKey(),
      ))!;
      // Force a deterministic SQLITE_BUSY result instead of testing elapsed time.
      await db.connection.writeLock((SqliteWriteContext writer) => writer.execute('PRAGMA busy_timeout = 0'));
      final ReceivePort events = ReceivePort();
      final StreamIterator<Object?> messages = StreamIterator<Object?>(events);
      final Isolate worker = await Isolate.spawn(_cipherInAnotherIsolate, (
        db.path,
        pair.bobAddress.getName(),
        await store.getLocalRegistrationId(),
        null,
        events.sendPort,
      ));
      Future<void> mutate() async {
        if (mutation == 'approve') {
          expect(await db.identityChanges.accept(pending), isTrue);
        } else if (mutation == 'reset') {
          await sessions.deleteSession(pair.bobAddress, clearIdentity: true);
        } else {
          await sessions.deleteAllSessions(pair.bobAddress.getName());
        }
      }

      SendPort? resume;
      try {
        expect(await messages.moveNext(), isTrue);
        resume = messages.current as SendPort;
        expect(await messages.moveNext(), isTrue);
        expect(messages.current, 'loaded');
        try {
          await expectLater(mutate(), throwsA(isA<SqliteException>().having((SqliteException error) => error.resultCode, 'busy', 5)));
          expect((await store.getIdentity(pair.bobAddress))!.serialize(), pending.trustedIdentityKey);
        } finally {
          resume.send('resume');
          resume = null;
          expect(await messages.moveNext(), isTrue);
        }
        expect(messages.current, 'committed');
        await mutate();
        expect(await store.containsSession(pair.bobAddress), isFalse);
        expect(
          (await store.getIdentity(pair.bobAddress))?.serialize(),
          mutation == 'approve'
              ? pending.candidateIdentityKey
              : mutation == 'reset'
              ? isNull
              : pending.trustedIdentityKey,
        );
        final String path = db.path;
        await db.close();
        db = await SignalKeyDatabase.open(path);
        expect(await SqliteProtocolStore(dao: db.dao, localRegistrationId: 1).containsSession(pair.bobAddress), isFalse);
      } finally {
        resume?.send('resume');
        await messages.cancel();
        events.close();
        worker.kill(priority: Isolate.immediate);
      }
    });
  }

  test('separate-isolate first-use decryption consumes a prekey once and preserves the next message', () async {
    await db.dao.deleteAll();
    final int registration = await pair.bobStore.getLocalRegistrationId();
    final SqliteProtocolStore receiver = SqliteProtocolStore(dao: db.dao, localRegistrationId: registration);
    await receiver.setLocalIdentityKeyPair(await pair.bobStore.getIdentityKeyPair());
    await receiver.storePreKey(31337, await pair.bobStore.loadPreKey(31337));
    await receiver.storeSignedPreKey(22, await pair.bobStore.loadSignedPreKey(22));
    await _copyKyberPreKey(pair.bobStore, receiver);
    final SignalEncryptionService encryptor = SignalEncryptionService(protocolStore: pair.aliceStore);
    final Uint8List first = await encryptor.encryptBytes(Uint8List.fromList(<int>[1]), pair.bobAddress);
    final Uint8List second = await encryptor.encryptBytes(Uint8List.fromList(<int>[2]), pair.bobAddress);
    await db.connection.writeLock((SqliteWriteContext writer) => writer.execute('PRAGMA busy_timeout = 0'));
    final ReceivePort events = ReceivePort();
    final StreamIterator<Object?> messages = StreamIterator<Object?>(events);
    final Isolate worker = await Isolate.spawn(_cipherInAnotherIsolate, (
      db.path,
      pair.aliceAddress.getName(),
      registration,
      first,
      events.sendPort,
    ));
    SendPort? resume;
    try {
      expect(await messages.moveNext(), isTrue);
      resume = messages.current as SendPort;
      expect(await messages.moveNext(), isTrue);
      expect(messages.current, 'loaded');
      final SignalDecryptionService decryptor = SignalDecryptionService(protocolStore: receiver);
      try {
        await expectLater(
          decryptor.decryptBytes(second, pair.aliceAddress),
          throwsA(isA<SqliteException>().having((SqliteException error) => error.resultCode, 'busy', 5)),
        );
        expect(await receiver.containsPreKey(31337), isTrue);
        expect(await receiver.getIdentity(pair.aliceAddress), isNull);
      } finally {
        resume.send('resume');
        resume = null;
        expect(await messages.moveNext(), isTrue);
      }
      expect(messages.current, <int>[1]);
      expect(await receiver.containsPreKey(31337), isFalse);
      expect((await decryptor.decryptBytes(second, pair.aliceAddress)).bytes, <int>[2]);
      await expectLater(decryptor.decryptBytes(first, pair.aliceAddress), throwsA(isA<DuplicateMessageException>()));
    } finally {
      resume?.send('resume');
      await messages.cancel();
      events.close();
      worker.kill(priority: Isolate.immediate);
    }
  });

  test('failed identity removal rolls back session deletion in the same operation', () async {
    final Uint8List before = (await store.loadSession(pair.bobAddress)).serialize();
    final IdentityKey pin = (await store.getIdentity(pair.bobAddress))!;
    await db.connection.execute(
      "CREATE TRIGGER refuse_identity_delete BEFORE DELETE ON CypherKey WHEN OLD.type = 'IDENTITY' BEGIN SELECT RAISE(ABORT, 'private-value'); END",
    );
    await expectLater(sessions.deleteSession(pair.bobAddress, clearIdentity: true), throwsA(_redactedSqlError));
    expect((await store.loadSession(pair.bobAddress)).serialize(), before);
    expect((await store.getIdentity(pair.bobAddress))!.serialize(), pin.serialize());
  });

  for (final bool commitFailure in <bool>[false, true]) {
    test('prekey decrypt rolls back ${commitFailure ? 'commit' : 'statement'} failure and can retry', () async {
      // Turn this native account into Bob, who has not seen Alice yet.
      await db.dao.deleteAll();
      final SqliteProtocolStore receiver = SqliteProtocolStore(
        dao: db.dao,
        localRegistrationId: await pair.bobStore.getLocalRegistrationId(),
      );
      await receiver.setLocalIdentityKeyPair(await pair.bobStore.getIdentityKeyPair());
      await receiver.storePreKey(31337, await pair.bobStore.loadPreKey(31337));
      await receiver.storeSignedPreKey(22, await pair.bobStore.loadSignedPreKey(22));
      await _copyKyberPreKey(pair.bobStore, receiver);
      final Uint8List ciphertext = await SignalEncryptionService(
        protocolStore: pair.aliceStore,
      ).encryptBytes(Uint8List.fromList(<int>[41, 42]), pair.bobAddress);
      final _ResetEvents events = _ResetEvents();
      final List<String> logs = <String>[];
      final SignalDecryptionService decryptor = SignalDecryptionService(
        protocolStore: receiver,
        eventSink: events,
        onLog: (LogLevel level, String message) => logs.add(message),
      );
      if (commitFailure) {
        // Deferred FK fails at COMMIT, after libsignal has returned plaintext.
        await db.connection.writeLock((SqliteWriteContext writer) async {
          await writer.execute('PRAGMA foreign_keys = ON');
          await writer.execute('CREATE TABLE commit_parent (id INTEGER PRIMARY KEY)');
          await writer.execute('CREATE TABLE commit_child (id INTEGER REFERENCES commit_parent(id) DEFERRABLE INITIALLY DEFERRED)');
          await writer.execute(
            "CREATE TRIGGER injected_failure AFTER INSERT ON CypherKey WHEN NEW.type = 'SESSION' BEGIN INSERT INTO commit_child VALUES (1); END",
          );
        });
      } else {
        await db.connection.execute(
          "CREATE TRIGGER injected_failure BEFORE DELETE ON CypherKey WHEN OLD.type = 'PRE_KEY' BEGIN SELECT RAISE(ABORT, 'private-value'); END",
        );
      }
      await expectLater(decryptor.decryptBytes(ciphertext, pair.aliceAddress), throwsA(_redactedSqlError));
      expect(await receiver.containsSession(pair.aliceAddress), isFalse);
      expect(await receiver.getIdentity(pair.aliceAddress), isNull);
      expect(await receiver.containsPreKey(31337), isTrue);
      expect(events.values.whereType<PeerSecureChannelRefreshed>(), isEmpty);
      expect(logs.join(), isNot(contains('private-value')));
      expect(
        events.values.whereType<PeerSecureChannelDecryptFailed>().every(
          (PeerSecureChannelDecryptFailed event) => event.kind.name == 'other',
        ),
        isTrue,
      );
      await db.connection.execute('DROP TRIGGER injected_failure');
      final DecryptionResult result = await decryptor.decryptBytes(ciphertext, pair.aliceAddress);
      expect(result.bytes, <int>[41, 42]);
      expect(await receiver.containsPreKey(31337), isFalse);
      expect(events.values.whereType<PeerSecureChannelRefreshed>(), hasLength(1));
    });
  }

  test('failed encrypt commit returns no ciphertext and does not advance the ratchet', () async {
    final Uint8List before = (await store.loadSession(pair.bobAddress)).serialize();
    await db.connection.writeLock((SqliteWriteContext writer) async {
      await writer.execute('PRAGMA foreign_keys = ON');
      await writer.execute('CREATE TABLE commit_parent (id INTEGER PRIMARY KEY)');
      await writer.execute('CREATE TABLE commit_child (id INTEGER REFERENCES commit_parent(id) DEFERRABLE INITIALLY DEFERRED)');
      await writer.execute(
        "CREATE TRIGGER injected_failure AFTER INSERT ON CypherKey WHEN NEW.type = 'SESSION' BEGIN INSERT INTO commit_child VALUES (1); END",
      );
    });
    final SignalEncryptionService encryptor = SignalEncryptionService(protocolStore: store);
    await expectLater(encryptor.encryptBytes(Uint8List.fromList(<int>[9]), pair.bobAddress), throwsA(_redactedSqlError));
    expect((await store.loadSession(pair.bobAddress)).serialize(), before);
    await db.connection.execute('DROP TRIGGER injected_failure');
    final Uint8List ciphertext = await encryptor.encryptBytes(Uint8List.fromList(<int>[9]), pair.bobAddress);
    expect((await SignalDecryptionService(protocolStore: pair.bobStore).decryptBytes(ciphertext, pair.aliceAddress)).bytes, <int>[9]);
  });

  test('a failed build after an accepted change restores the original pin and session', () async {
    final IdentityKey pin = (await store.getIdentity(pair.bobAddress))!;
    final Uint8List before = (await store.loadSession(pair.bobAddress)).serialize();
    final PreKeyBundle valid = await _bundle(pair.bobStore);
    final PreKeyBundle invalid = withKyberPreKey(
      PreKeyBundle(
        valid.getRegistrationId(),
        valid.getDeviceId(),
        valid.getPreKeyId(),
        valid.getPreKey(),
        valid.getSignedPreKeyId(),
        valid.getSignedPreKey(),
        Uint8List(64),
        generateIdentityKeyPair().getPublicKey(),
      ),
      (valid as SignalPreKeyBundle).kyberPreKey!,
    );
    // The verifier accepts the new key, which then fails signature
    // verification. Neither write may survive the failure.
    final FakeIdentityVerifier verifier = FakeIdentityVerifier();
    await expectLater(
      SignalSessionService(protocolStore: store, identityVerifier: verifier).buildSession(pair.bobAddress, invalid),
      throwsA(isA<InvalidKeyException>()),
    );
    expect(verifier.replacements, isEmpty);
    expect((await store.getIdentity(pair.bobAddress))!.serialize(), pin.serialize());
    expect((await store.loadSession(pair.bobAddress)).serialize(), before);
  });

  test('transaction scope rejects nesting and escaped async access', () async {
    final Completer<void> release = Completer<void>();
    late Future<void> escaped;
    await store.runProtocolTransaction(() async {
      await expectLater(store.runProtocolTransaction(() async {}), throwsStateError);
      escaped = release.future.then((_) => store.deleteSession(pair.bobAddress));
    });
    final Future<void> rejected = expectLater(escaped, throwsStateError);
    release.complete();
    await rejected;
    expect(await store.containsSession(pair.bobAddress), isTrue);
  });

  test('another account can commit while a native cipher is paused', () async {
    final SignalKeyDatabase other = await SignalKeyDatabase.open('${directory.path}/other.db');
    try {
      final SqliteProtocolStore isolated = SqliteProtocolStore(dao: other.dao, localRegistrationId: 1);
      const SignalProtocolAddress peer = SignalProtocolAddress('other-peer', 1);
      await isolated.setLocalIdentityKeyPair(await pair.aliceStore.getIdentityKeyPair());
      await isolated.saveIdentity(peer, (await pair.bobStore.getIdentityKeyPair()).getPublicKey());
      await isolated.storeSession(peer, await store.loadSession(pair.bobAddress));
      store.pauseNextLoad = true;
      final Future<Uint8List> encrypting = SignalEncryptionService(protocolStore: store).encryptBytes(Uint8List(1), pair.bobAddress);
      await store.loaded.future;
      try {
        final Uint8List message = await SignalEncryptionService(protocolStore: isolated).encryptBytes(Uint8List(1), peer);
        expect(message, isNotEmpty);
      } finally {
        store.resume.complete();
        await encrypting;
      }
    } finally {
      await other.close();
    }
  });

  test('close waits for the active cipher transaction and committed state survives reopen', () async {
    final Uint8List before = (await store.loadSession(pair.bobAddress)).serialize();
    final String path = db.path;
    store.pauseNextLoad = true;
    final Future<Uint8List> encrypting = SignalEncryptionService(protocolStore: store).encryptBytes(Uint8List(1), pair.bobAddress);
    await store.loaded.future;
    final Future<void> closing = db.close();
    store.resume.complete();
    final Uint8List message = await encrypting;
    await closing;
    db = await SignalKeyDatabase.open(path);
    final SqliteProtocolStore reopened = SqliteProtocolStore(dao: db.dao, localRegistrationId: 1);
    expect((await reopened.loadSession(pair.bobAddress)).serialize(), isNot(equals(before)));
    expect((await SignalDecryptionService(protocolStore: pair.bobStore).decryptBytes(message, pair.aliceAddress)).bytes, <int>[0]);
  });

  for (final String operation in <String>['deleteSession', 'deleteAllSessions', 'reset']) {
    test('a paused encrypt cannot resurrect a session after $operation', () async {
      store.pauseNextLoad = true;
      final Future<Uint8List> encrypting = SignalEncryptionService(
        protocolStore: store,
      ).encryptBytes(Uint8List.fromList(<int>[1]), pair.bobAddress);
      await store.loaded.future;
      // SQLite keys on name only; a different numeric device ID must share the lock.
      final SignalProtocolAddress alias = SignalProtocolAddress(pair.bobAddress.getName(), 99);
      final Future<void> deleting = operation == 'deleteAllSessions'
          ? sessions.deleteAllSessions(alias.getName())
          : sessions.deleteSession(alias, clearIdentity: operation == 'reset');
      try {
        await _pumpEventQueue();
        expect(await store.containsSession(pair.bobAddress), isTrue, reason: 'deletion must wait for the active cipher');
      } finally {
        store.resume.complete();
        await encrypting;
        await deleting;
      }
      expect(await store.containsSession(pair.bobAddress), isFalse, reason: 'old cipher must not write after deletion');
      expect(await store.getIdentity(pair.bobAddress), operation == 'reset' ? isNull : isNotNull);
    });
  }

  for (final bool removingDevice in <bool>[false, true]) {
    test('public ${removingDevice ? 'device removal' : 'restore'} waits for cipher and preserves durable trust', () async {
      final IdentityKey pin = (await store.getIdentity(pair.bobAddress))!;
      final IdentityChange pending = (await db.identityChanges.observe(
        pair.bobAddress.getName(),
        generateIdentityKeyPair().getPublicKey(),
      ))!;
      expect(await db.identityChanges.reject(pending), isTrue);
      const SignalProtocolAddress sibling = SignalProtocolAddress('bob::other-device', 1);
      await store.saveIdentity(sibling, pin);
      await store.storeSession(sibling, await store.loadSession(pair.bobAddress));
      final Uint8List siblingSession = (await store.loadSession(sibling)).serialize();
      final _ResetEvents events = _ResetEvents();
      final SignalCodec codec = _resetCodec(store, events);
      store.pauseNextLoad = true;
      final Future<Uint8List> encrypting = SignalEncryptionService(
        protocolStore: store,
      ).encryptBytes(Uint8List.fromList(<int>[5]), pair.bobAddress);
      await store.loaded.future;
      final Future<void> reset = removingDevice
          ? codec.removeSession(pair.bobAddress.getName())
          : codec.resetPeerSession(pair.bobAddress.getName());
      try {
        await _pumpEventQueue();
        expect(await store.containsSession(pair.bobAddress), isTrue);
        expect(events.values, isEmpty, reason: 'no successful reset before the cipher releases');
      } finally {
        store.resume.complete();
        await encrypting;
        await reset;
      }
      // Duplicate lifecycle events must not erase the remaining trust state.
      if (removingDevice) {
        await codec.removeSession(pair.bobAddress.getName());
      } else {
        await codec.resetPeerSession(pair.bobAddress.getName());
      }
      expect(events.values.whereType<PeerSecureChannelReset>(), hasLength(removingDevice ? 0 : 2));
      final String path = db.path;
      await db.close();
      db = await SignalKeyDatabase.open(path);
      final SqliteProtocolStore reopened = SqliteProtocolStore(dao: db.dao, localRegistrationId: 7);
      expect(await reopened.containsSession(pair.bobAddress), isFalse);
      expect((await reopened.getIdentity(pair.bobAddress))!.serialize(), pin.serialize());
      final IdentityChange after = (await db.identityChanges.get(pair.bobAddress.getName()))!;
      expect(after.revision, pending.revision);
      expect(after.status, IdentityChangeStatus.rejected);
      expect(await db.identityChanges.accept(pending), isFalse, reason: 'reset must not undo a rejection');
      expect((await reopened.loadSession(sibling)).serialize(), siblingSession);
      expect((await reopened.getIdentity(sibling))!.serialize(), pin.serialize());
    });

    test('failed public ${removingDevice ? 'device removal' : 'restore'} preserves trust and emits no success', () async {
      final IdentityKey pin = (await store.getIdentity(pair.bobAddress))!;
      final Uint8List session = (await store.loadSession(pair.bobAddress)).serialize();
      final IdentityChange pending = (await db.identityChanges.observe(
        pair.bobAddress.getName(),
        generateIdentityKeyPair().getPublicKey(),
      ))!;
      final _ResetEvents events = _ResetEvents();
      final SignalCodec codec = _resetCodec(store, events);
      await db.connection.execute(
        "CREATE TRIGGER refuse_session_delete BEFORE DELETE ON CypherKey WHEN OLD.type = 'SESSION' BEGIN SELECT RAISE(ABORT, 'injected failure'); END",
      );
      await expectLater(
        removingDevice ? codec.removeSession(pair.bobAddress.getName()) : codec.resetPeerSession(pair.bobAddress.getName()),
        throwsA(isA<Exception>()),
      );
      expect(events.values, isEmpty);
      expect((await store.getIdentity(pair.bobAddress))!.serialize(), pin.serialize());
      expect((await store.loadSession(pair.bobAddress)).serialize(), session);
      final IdentityChange after = (await db.identityChanges.get(pair.bobAddress.getName()))!;
      expect(after.revision, pending.revision);
      expect(after.status, IdentityChangeStatus.pending);
    });
  }

  test('acceptance waits for the old cipher and removes its final session write', () async {
    final IdentityKey candidate = generateIdentityKeyPair().getPublicKey();
    final IdentityChange pending = (await db.identityChanges.observe(pair.bobAddress.getName(), candidate))!;
    store.pauseNextLoad = true;
    final Future<Uint8List> encrypting = SignalEncryptionService(
      protocolStore: store,
    ).encryptBytes(Uint8List.fromList(<int>[2]), pair.bobAddress);
    await store.loaded.future;
    final Future<bool> accepting = db.identityChanges.accept(pending);
    try {
      await _pumpEventQueue();
      expect((await store.getIdentity(pair.bobAddress))!.serialize(), pending.trustedIdentityKey);
    } finally {
      store.resume.complete();
      await encrypting;
      expect(await accepting, isTrue);
    }
    expect((await store.getIdentity(pair.bobAddress))!.serialize(), candidate.serialize());
    expect(await store.containsSession(pair.bobAddress), isFalse);
  });

  test('session mutations and decisions queue by stored name; another peer can proceed', () async {
    final String name = pair.bobAddress.getName();
    final IdentityKey candidate = generateIdentityKeyPair().getPublicKey();
    final IdentityChange pending = (await db.identityChanges.observe(name, candidate))!;
    final Completer<void> held = Completer<void>();
    final Completer<void> release = Completer<void>();
    final Future<void> holder = sessionCryptoMutex.run(name, () async {
      held.complete();
      await release.future;
    });
    await held.future;
    final List<String> completed = <String>[];
    final PreKeyBundle bundle = await _bundle(pair.bobStore);
    final SignalProtocolAddress alias = SignalProtocolAddress(name, 99);
    final List<Future<void>> queued = <Future<void>>[
      db.identityChanges.observe(name, candidate).then((_) => completed.add('observe')),
      sessions.buildSession(alias, bundle).then((_) => completed.add('build')),
      db.identityChanges.reject(pending).then((_) => completed.add('reject')),
      sessions.removeIdentity(alias).then((_) => completed.add('remove identity')),
    ];
    try {
      await sessions.buildSession(const SignalProtocolAddress('independent-device', 1), await _bundle(pair.bobStore));
      expect(await store.containsSession(const SignalProtocolAddress('independent-device', 1)), isTrue);
      await _pumpEventQueue();
      expect(completed, isEmpty);
    } finally {
      release.complete();
      await holder;
      await Future.wait(queued);
    }
    expect(completed, <String>['observe', 'build', 'reject', 'remove identity']);
    expect(sessionCryptoMutex.isBusy(name), isFalse);
  });

  test('inbound prekey service and decrypt service wait for the same peer lock', () async {
    final SignalEncryptionService encryptor = SignalEncryptionService(protocolStore: pair.aliceStore);
    final Uint8List ciphertext = await encryptor.encryptBytes(Uint8List.fromList(<int>[3]), pair.bobAddress);
    // Each consumer has a separate store so both can consume this first message.
    final InMemoryProtocolStore secondReceiver = InMemoryProtocolStore(
      identityKeyPair: await pair.bobStore.getIdentityKeyPair(),
      localAddressId: await pair.bobStore.getLocalRegistrationId(),
    );
    await secondReceiver.storePreKey(31337, await pair.bobStore.loadPreKey(31337));
    await secondReceiver.storeSignedPreKey(22, await pair.bobStore.loadSignedPreKey(22));
    await _copyKyberPreKey(pair.bobStore, secondReceiver);
    final String name = pair.aliceAddress.getName();
    final Completer<void> held = Completer<void>();
    final Completer<void> release = Completer<void>();
    final Future<void> holder = sessionCryptoMutex.run(name, () async {
      held.complete();
      await release.future;
    });
    await held.future;
    final List<String> completed = <String>[];
    final Future<void> processing = SignalSessionService(
      protocolStore: pair.bobStore,
    ).processPreKeyMessage(pair.aliceAddress, ciphertext).then((_) => completed.add('prekey'));
    final Future<void> decrypting = SignalDecryptionService(
      protocolStore: secondReceiver,
    ).decryptBytes(ciphertext, pair.aliceAddress).then((_) => completed.add('decrypt'));
    try {
      await _pumpEventQueue();
      expect(completed, isEmpty);
    } finally {
      release.complete();
      await holder;
      await Future.wait(<Future<void>>[processing, decrypting]);
    }
    expect(completed, <String>['prekey', 'decrypt']);
  });

  test('an invalid bundle releases the operation lock for the next mutation', () async {
    final PreKeyBundle valid = await _bundle(pair.bobStore);
    final PreKeyBundle invalid = withKyberPreKey(
      PreKeyBundle(
        valid.getRegistrationId(),
        valid.getDeviceId(),
        valid.getPreKeyId(),
        valid.getPreKey(),
        valid.getSignedPreKeyId(),
        valid.getSignedPreKey(),
        Uint8List(64),
        valid.getIdentityKey(),
      ),
      (valid as SignalPreKeyBundle).kyberPreKey!,
    );
    final Future<void> failure = expectLater(sessions.buildSession(pair.bobAddress, invalid), throwsA(isA<InvalidKeyException>()));
    final Future<void> deletion = sessions.deleteSession(pair.bobAddress);
    await Future.wait(<Future<void>>[failure, deletion]);
    expect(await store.containsSession(pair.bobAddress), isFalse);
    expect(sessionCryptoMutex.isBusy(pair.bobAddress.getName()), isFalse);
  });
}

// A single event-loop turn drains runnable async work; no wall-clock delay or race timeout.
Future<void> _pumpEventQueue() => Future<void>(() {});

Future<PreKeyBundle> _bundle(InMemoryProtocolStore store) async {
  final ECKeyPair signed = Curve.generateKeyPair();
  final IdentityKeyPair identity = await store.getIdentityKeyPair();
  final PreKeyRecord oneTime = await store.loadPreKey(31337);
  return withKyberPreKey(
    PreKeyBundle(
      await store.getLocalRegistrationId(),
      1,
      31337,
      oneTime.getKeyPair().publicKey,
      22,
      signed.publicKey,
      Curve.calculateSignature(identity.getPrivateKey(), signed.publicKey.serialize()),
      identity.getPublicKey(),
    ),
    await publishKyberPreKey(store),
  );
}

Future<void> _copyKyberPreKey(SignalProtocolStore from, SignalProtocolStore to) async {
  final int id = (await from.kyberLastResortPreKeyIds()).single;
  await to.storeKyberPreKey(id, (await from.loadKyberPreKey(id))!, lastResort: true);
}

/// Pauses after loading a REAL serialized SQLite record, before cipher mutation.
class _PausedStore extends SqliteProtocolStore {
  bool pauseNextLoad = false;
  final Completer<void> loaded = Completer<void>();
  final Completer<void> resume = Completer<void>();

  _PausedStore({required super.dao, required super.localRegistrationId});

  // The engine reads the session as raw bytes (AM-1809).
  @override
  Future<Uint8List?> loadSessionBytes(SignalProtocolAddress address) async {
    final Uint8List? snapshot = await super.loadSessionBytes(address);
    if (pauseNextLoad) {
      pauseNextLoad = false;
      loaded.complete();
      await resume.future;
    }
    return snapshot;
  }
}

SignalCodec _resetCodec(SignalProtocolStore store, CryptoEventSink events) => SignalCodec(
  encryptionService: SignalEncryptionService(protocolStore: store),
  decryptionService: SignalDecryptionService(protocolStore: store),
  compressionService: CompressionService(),
  preKeyProvider: _NoResetPreKeys(),
  encryptionPolicy: const EncryptionPolicy(plaintextEventTypes: <String>{}),
  eventSink: events,
  sessionService: SignalSessionService(protocolStore: store),
  bundleBuilder: PreKeyBundleBuilder(),
);

class _NoResetPreKeys implements PreKeyProvider {
  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async => throw StateError('reset must not fetch keys');
}

class _ResetEvents implements CryptoEventSink {
  final List<CryptoEvent> values = <CryptoEvent>[];
  @override
  void add(CryptoEvent event) => values.add(event);
}

// A separate Dart isolate has its own sessionCryptoMutex and its own DB pool.
Future<void> _cipherInAnotherIsolate((String, String, int, Uint8List?, SendPort) args) async {
  final ReceivePort commands = ReceivePort();
  SignalKeyDatabase? database;
  try {
    database = await SignalKeyDatabase.open(args.$1);
    final _PausedStore isolated = _PausedStore(dao: database.dao, localRegistrationId: args.$3);
    isolated.pauseNextLoad = true;
    args.$5.send(commands.sendPort);
    final SignalProtocolAddress peer = SignalProtocolAddress(args.$2, 1);
    final Uint8List? ciphertext = args.$4;
    final Future<Uint8List> operation = ciphertext == null
        ? SignalEncryptionService(protocolStore: isolated).encryptBytes(Uint8List.fromList(<int>[7]), peer)
        : SignalDecryptionService(protocolStore: isolated).decryptBytes(ciphertext, peer).then((DecryptionResult result) => result.bytes);
    // Report setup/early failures instead of leaving the parent's barrier hung.
    await Future.any<void>(<Future<void>>[isolated.loaded.future, operation.then<void>((_) => throw StateError('cipher did not pause'))]);
    args.$5.send('loaded');
    await commands.first;
    isolated.resume.complete();
    final Uint8List result = await operation;
    await database.close();
    database = null;
    args.$5.send(ciphertext == null ? 'committed' : result);
  } catch (error) {
    args.$5.send('failed: ${error.runtimeType}');
  } finally {
    await database?.close();
    commands.close();
  }
}

final Matcher _redactedSqlError = isA<SqliteException>()
    .having((SqliteException error) => error.causingStatement, 'SQL', isNull)
    .having((SqliteException error) => error.parametersToStatement, 'parameters', isNull)
    .having((SqliteException error) => error.toString(), 'message', isNot(contains('private-value')));
