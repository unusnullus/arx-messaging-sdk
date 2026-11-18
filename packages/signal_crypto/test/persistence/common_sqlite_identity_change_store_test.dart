import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' show IdentityKey, IdentityKeyPair, generateIdentityKeyPair;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/src/protocol/session_crypto_mutex.dart';
import 'package:sqlite3/sqlite3.dart';
import 'package:test/test.dart';

void main() {
  late Database db;
  late CommonSqliteIdentityChangeStore store;
  late IdentityKeyPair local;
  late IdentityKey trusted;
  late IdentityKey candidate;
  late _Barrier barrier;
  const String peer = '123::installation-a';
  const String sibling = '123::installation-b';
  final Uint8List session = Uint8List.fromList(<int>[1, 2, 3]);

  void put(String id, CypherKeyType type, Uint8List bytes, [Database? target]) {
    (target ?? db).execute('INSERT OR REPLACE INTO CypherKey VALUES (?, ?, ?)', <Object?>[id, type.value, bytes]);
  }

  Uint8List? read(String id, CypherKeyType type) {
    final ResultSet rows = db.select('SELECT key FROM CypherKey WHERE id = ? AND type = ?', <Object?>[id, type.value]);
    return rows.isEmpty ? null : rows.single['key'] as Uint8List;
  }

  Future<IdentityChange> observe([IdentityKey? key]) async => (await store.observe(peer, key ?? candidate))!;

  setUp(() {
    db = sqlite3.openInMemory();
    db.execute('CREATE TABLE CypherKey (id TEXT, type TEXT, key BLOB NOT NULL, PRIMARY KEY (id, type))');
    barrier = _Barrier();
    store = CommonSqliteIdentityChangeStore(db, afterWrite: barrier.flush);
    local = generateIdentityKeyPair();
    trusted = generateIdentityKeyPair().getPublicKey();
    candidate = generateIdentityKeyPair().getPublicKey();
    put('__local__', CypherKeyType.identity, local.serialize());
    put(peer, CypherKeyType.identity, trusted.serialize());
    put(peer, CypherKeyType.session, session);
  });
  tearDown(() => db.dispose());

  test('observation/rejection keep trust and sessions, and duplicate delivery cannot undo rejection', () async {
    final IdentityChange pending = await observe();
    expect(pending.localIdentityKey, local.getPublicKey().serialize());
    expect(read(peer, CypherKeyType.identity), trusted.serialize());
    expect(read(peer, CypherKeyType.session), session);
    expect(await store.reject(pending), isTrue);
    store = CommonSqliteIdentityChangeStore(db, afterWrite: barrier.flush);
    final IdentityChange rejected = await observe();
    expect(rejected.revision, pending.revision);
    expect(rejected.status, IdentityChangeStatus.rejected);
    expect(await store.accept(pending), isFalse);
    expect(await store.observe(peer, trusted), isNull);
    expect((await store.get(peer))!.status, IdentityChangeStatus.rejected);
    expect(await store.accept(rejected), isTrue);
    expect(read(peer, CypherKeyType.identity), candidate.serialize());
    expect(read(peer, CypherKeyType.session), isNull);
    expect(await store.get(peer), isNull);
  });

  test('candidate replacement, ABA and altered snapshots cannot approve unseen keys', () async {
    final IdentityChange first = await observe();
    await observe(generateIdentityKeyPair().getPublicKey());
    final IdentityChange current = await observe();
    expect(current.revision, isNot(first.revision));
    expect(await store.accept(first), isFalse);
    for (final String field in <String>['local', 'trusted', 'candidate']) {
      final Uint8List other = generateIdentityKeyPair().getPublicKey().serialize();
      final IdentityChange forged = IdentityChange(
        peerId: current.peerId,
        revision: current.revision,
        status: current.status,
        localIdentityKey: field == 'local' ? other : current.localIdentityKey,
        trustedIdentityKey: field == 'trusted' ? other : current.trustedIdentityKey,
        candidateIdentityKey: field == 'candidate' ? other : current.candidateIdentityKey,
      );
      expect(await store.accept(forged), isFalse);
      expect(await store.reject(forged), isFalse);
    }
    expect(read(peer, CypherKeyType.identity), trusted.serialize());
    expect(await store.accept(current), isTrue);
  });

  test('acceptance touches only the chosen device identity, session and decision', () async {
    put(sibling, CypherKeyType.identity, trusted.serialize());
    put(sibling, CypherKeyType.session, session);
    final IdentityChange other = (await store.observe(sibling, candidate))!;
    for (final CypherKeyType type in <CypherKeyType>[CypherKeyType.preKey, CypherKeyType.signedPreKey, CypherKeyType.senderKey]) {
      put(peer, type, session);
    }
    expect(await store.accept(await observe()), isTrue);
    expect(read(peer, CypherKeyType.session), isNull);
    expect(read(peer, CypherKeyType.identity), candidate.serialize());
    expect(read('__local__', CypherKeyType.identity), local.serialize());
    expect(read(sibling, CypherKeyType.identity), trusted.serialize());
    expect(read(sibling, CypherKeyType.session), session);
    expect((await store.get(sibling))!.revision, other.revision);
    for (final CypherKeyType type in <CypherKeyType>[CypherKeyType.preKey, CypherKeyType.signedPreKey, CypherKeyType.senderKey]) {
      expect(read(peer, type), session);
    }
  });

  for (final String changed in <String>['local', 'trusted', 'missing']) {
    test('$changed pin invalidates a displayed decision without discarding it', () async {
      final IdentityChange expected = await observe();
      if (changed == 'missing') {
        db.execute('DELETE FROM CypherKey WHERE id = ? AND type = ?', <Object?>[peer, CypherKeyType.identity.value]);
      } else {
        put(
          changed == 'local' ? '__local__' : peer,
          CypherKeyType.identity,
          changed == 'local' ? generateIdentityKeyPair().serialize() : generateIdentityKeyPair().getPublicKey().serialize(),
        );
      }
      expect(await store.accept(expected), isFalse);
      expect(await store.reject(expected), isFalse);
      expect((await store.get(peer))!.revision, expected.revision);
      expect(read(peer, CypherKeyType.session), session);
    });
  }

  test('same keys in a different account database do not authorize approval', () async {
    final Database other = sqlite3.openInMemory();
    addTearDown(other.dispose);
    other.execute('CREATE TABLE CypherKey (id TEXT, type TEXT, key BLOB NOT NULL, PRIMARY KEY (id, type))');
    put('__local__', CypherKeyType.identity, local.serialize(), other);
    put(peer, CypherKeyType.identity, trusted.serialize(), other);
    final CommonSqliteIdentityChangeStore second = CommonSqliteIdentityChangeStore(other, afterWrite: () async {});
    final IdentityChange a = await observe();
    final IdentityChange b = (await second.observe(peer, candidate))!;
    expect(await store.accept(b), isFalse);
    expect(await second.accept(a), isFalse);
  });

  test('SQL refusal rolls back pin/session/decision and redacts diagnostic details', () async {
    final IdentityChange expected = await observe();
    final int flushed = barrier.calls;
    db.execute(
      "CREATE TRIGGER refuse BEFORE DELETE ON CypherKey WHEN OLD.type = 'SESSION' BEGIN SELECT RAISE(ABORT, 'private-peer-key'); END",
    );
    await expectLater(
      store.accept(expected),
      throwsA(isA<SqliteException>().having((SqliteException e) => e.toString(), 'redacted', isNot(contains('private-peer-key')))),
    );
    expect(barrier.calls, flushed);
    expect(read(peer, CypherKeyType.identity), trusted.serialize());
    expect(read(peer, CypherKeyType.session), session);
    expect((await store.get(peer))!.revision, expected.revision);
    db.execute('DROP TRIGGER refuse');
    expect(await store.accept(expected), isTrue);
  });

  test('all decision readers on the connection wait for durability across peers and store instances', () async {
    final Completer<void> entered = Completer<void>();
    final Completer<void> release = Completer<void>();
    addTearDown(() {
      if (!release.isCompleted) release.complete();
    });
    barrier.action = () async {
      entered.complete();
      await release.future;
    };
    bool returned = false;
    final Future<IdentityChange> pending = observe().then((IdentityChange value) {
      returned = true;
      return value;
    });
    await entered.future;
    bool readReturned = false;
    final Future<IdentityChange?> queued = store.get(peer).then((IdentityChange? value) {
      readReturned = true;
      return value;
    });
    bool siblingReturned = false;
    final CommonSqliteIdentityChangeStore second = CommonSqliteIdentityChangeStore(db, afterWrite: barrier.flush);
    final Future<IdentityChange?> siblingRead = second.get(sibling).then((IdentityChange? value) {
      siblingReturned = true;
      return value;
    });
    await Future<void>.delayed(Duration.zero);
    expect(siblingReturned, isFalse);
    expect(returned, isFalse);
    expect(readReturned, isFalse);
    release.complete();
    final IdentityChange change = await pending;
    expect(await siblingRead, isNull);
    expect((await queued)!.revision, change.revision);
    expect(barrier.calls, 1);
  });

  test('a barrier cannot reenter a decision before reacquiring the held peer mutex', () async {
    barrier.action = () async {
      expect(() => store.get(peer), throwsStateError);
      expect(() => store.observe(peer, candidate), throwsStateError);
    };
    expect((await observe()).candidateIdentityKey, candidate.serialize());
  });

  test('decision waits for an earlier participating cipher operation on its peer', () async {
    final Completer<void> entered = Completer<void>();
    final Completer<void> release = Completer<void>();
    addTearDown(() {
      if (!release.isCompleted) release.complete();
    });
    final Future<void> cipher = sessionCryptoMutex.run(peer, () async {
      entered.complete();
      await release.future;
      put(peer, CypherKeyType.session, Uint8List.fromList(<int>[9]));
    });
    await entered.future;
    final Future<IdentityChange> pending = observe();
    expect(await store.get(sibling), isNull);
    expect(read(peer, CypherKeyType.identityDecision), isNull);
    release.complete();
    await cipher;
    expect(await store.accept(await pending), isTrue);
    expect(read(peer, CypherKeyType.session), isNull);
  });

  for (final String operation in <String>['observe', 'accept', 'reject']) {
    test('$operation persistence failure never reports success and disables later decisions', () async {
      final IdentityChange expected = await observe();
      barrier.action = () async => throw StateError('private-backend-detail');
      final Future<Object?> failure = switch (operation) {
        'observe' => store.observe(peer, generateIdentityKeyPair().getPublicKey()),
        'accept' => store.accept(expected),
        _ => store.reject(expected),
      };
      final Matcher redacted = throwsA(
        isA<IdentityChangePersistenceException>().having(
          (IdentityChangePersistenceException e) => e.toString(),
          'redacted',
          isNot(contains('private-backend-detail')),
        ),
      );
      await expectLater(failure, redacted);
      final int calls = barrier.calls;
      barrier.action = null;
      await expectLater(store.get(peer), redacted);
      await expectLater(store.observe(peer, candidate), redacted);
      await expectLater(store.accept(expected), redacted);
      await expectLater(store.reject(expected), redacted);
      expect(barrier.calls, calls);
    });
  }

  test('corrupt and unknown decision records fail closed without exposing stored data', () async {
    for (final String record in <String>['private-record', '{"version":2,"peerId":"private-peer"}']) {
      put(peer, CypherKeyType.identityDecision, Uint8List.fromList(utf8.encode(record)));
      await expectLater(store.get(peer), throwsA(isA<FormatException>().having((FormatException e) => e.source, 'source', isNull)));
      await expectLater(observe(), throwsFormatException);
      expect(read(peer, CypherKeyType.identity), trusted.serialize());
    }
  });
}

class _Barrier {
  int calls = 0;
  Future<void> Function()? action;
  Future<void> flush() async {
    calls++;
    await action?.call();
  }
}
