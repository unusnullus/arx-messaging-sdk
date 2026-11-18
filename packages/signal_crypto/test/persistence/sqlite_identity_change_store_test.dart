import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' show IdentityKey, IdentityKeyPair, generateIdentityKeyPair;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:sqlite3/common.dart' show SqliteException;
import 'package:test/test.dart';

void main() {
  late Directory directory;
  late SignalKeyDatabase db;
  late IdentityKeyPair local;
  late IdentityKey trusted;
  late IdentityKey candidate;
  const String peer = '123::installation-a';
  const String sibling = '123::installation-b';
  final Uint8List session = Uint8List.fromList(<int>[1, 2, 3]);

  Future<void> put(String id, CypherKeyType type, Uint8List bytes, {SignalKeyDatabase? database}) =>
      (database ?? db).dao.insert(CypherKeyEntity(id: id, type: type, key: bytes));

  Future<Uint8List?> read(String id, CypherKeyType type) async {
    final List<Map<String, dynamic>> rows = await db.dao.selectByIdAndType(id, type);
    return rows.isEmpty ? null : rows.single['key'] as Uint8List;
  }

  Future<IdentityChange> observe([IdentityKey? key]) async => (await db.identityChanges.observe(peer, key ?? candidate))!;

  Future<void> reopen() async {
    await db.close();
    db = await SignalKeyDatabase.open('${directory.path}/keys.db');
  }

  setUp(() async {
    directory = await Directory.systemTemp.createTemp('identity-decisions-');
    db = await SignalKeyDatabase.open('${directory.path}/keys.db');
    local = generateIdentityKeyPair();
    trusted = generateIdentityKeyPair().getPublicKey();
    candidate = generateIdentityKeyPair().getPublicKey();
    await put('__local__', CypherKeyType.identity, local.serialize());
    await put(peer, CypherKeyType.identity, trusted.serialize());
    await put(peer, CypherKeyType.session, session);
  });

  tearDown(() async {
    await db.close();
    await directory.delete(recursive: true);
  });

  test('observation preserves trust and session; pending decision survives reopening', () async {
    final IdentityChange change = await observe();
    expect(change.peerId, peer);
    expect(change.status, IdentityChangeStatus.pending);
    expect(change.localIdentityKey, local.getPublicKey().serialize());
    expect(change.trustedIdentityKey, trusted.serialize());
    expect(change.candidateIdentityKey, candidate.serialize());
    expect(await read(peer, CypherKeyType.identity), trusted.serialize());
    expect(await read(peer, CypherKeyType.session), session);
    await reopen();
    final IdentityChange restored = (await db.identityChanges.get(peer))!;
    expect(restored.revision, change.revision);
    expect(restored.candidateIdentityKey, change.candidateIdentityKey);
    expect((await observe()).revision, change.revision);
    expect(await db.identityChanges.observe(peer, trusted), isNull);
    expect((await db.identityChanges.get(peer))!.revision, change.revision);
  });

  test('rejection survives duplicate delivery and reopening; stale approval is refused', () async {
    final IdentityChange pending = await observe();
    expect(await db.identityChanges.reject(pending), isTrue);
    await reopen();
    final IdentityChange rejected = await observe();
    expect(rejected.status, IdentityChangeStatus.rejected);
    expect(rejected.revision, pending.revision);
    expect(await db.identityChanges.accept(pending), isFalse);
    expect(await db.identityChanges.reject(rejected), isTrue);
    expect(await read(peer, CypherKeyType.identity), trusted.serialize());
    expect(await read(peer, CypherKeyType.session), session);
    // Reconsideration requires the fresh rejected snapshot to be shown again.
    expect(await db.identityChanges.accept(rejected), isTrue);
  });

  test('candidate substitution and an ABA sequence invalidate old approvals', () async {
    final IdentityChange first = await observe();
    final IdentityChange replacement = await observe(generateIdentityKeyPair().getPublicKey());
    expect(await db.identityChanges.accept(first), isFalse);
    final IdentityChange returned = await observe();
    expect(returned.revision, isNot(first.revision));
    expect(await db.identityChanges.reject(replacement), isFalse);
    expect(await db.identityChanges.accept(first), isFalse);
    expect(await db.identityChanges.accept(returned), isTrue);
  });

  test('a revision alone cannot approve keys that differ from the displayed snapshot', () async {
    final IdentityChange actual = await observe();
    for (final String field in <String>['local', 'trusted', 'candidate']) {
      final Uint8List different = generateIdentityKeyPair().getPublicKey().serialize();
      final IdentityChange altered = IdentityChange(
        peerId: actual.peerId,
        revision: actual.revision,
        status: actual.status,
        localIdentityKey: field == 'local' ? different : actual.localIdentityKey,
        trustedIdentityKey: field == 'trusted' ? different : actual.trustedIdentityKey,
        candidateIdentityKey: field == 'candidate' ? different : actual.candidateIdentityKey,
      );
      expect(await db.identityChanges.accept(altered), isFalse);
      expect(await db.identityChanges.reject(altered), isFalse);
      expect(await read(peer, CypherKeyType.identity), trusted.serialize());
    }
    expect(await db.identityChanges.accept(actual), isTrue);
  });

  test('approval invalidates only the matching device session and decision', () async {
    await put(sibling, CypherKeyType.identity, trusted.serialize());
    await put(sibling, CypherKeyType.session, session);
    final IdentityChange siblingDecision = (await db.identityChanges.observe(sibling, candidate))!;
    for (final CypherKeyType type in <CypherKeyType>[CypherKeyType.preKey, CypherKeyType.signedPreKey, CypherKeyType.senderKey]) {
      await put(peer, type, session);
    }
    final IdentityChange change = await observe();
    expect(await db.identityChanges.accept(change), isTrue);
    expect(await read(peer, CypherKeyType.identity), candidate.serialize());
    expect(await read(peer, CypherKeyType.session), isNull);
    expect(await db.identityChanges.get(peer), isNull);
    expect(await db.identityChanges.accept(change), isFalse);
    expect(await read('__local__', CypherKeyType.identity), local.serialize());
    expect(await read(sibling, CypherKeyType.identity), trusted.serialize());
    expect(await read(sibling, CypherKeyType.session), session);
    expect((await db.identityChanges.get(sibling))!.revision, siblingDecision.revision);
    for (final CypherKeyType type in <CypherKeyType>[CypherKeyType.preKey, CypherKeyType.signedPreKey, CypherKeyType.senderKey]) {
      expect(await read(peer, type), session);
    }
  });

  test('changed or deleted trusted pin cannot be overwritten by an old decision', () async {
    final IdentityChange change = await observe();
    final Uint8List other = generateIdentityKeyPair().getPublicKey().serialize();
    await put(peer, CypherKeyType.identity, other);
    expect(await db.identityChanges.accept(change), isFalse);
    expect(await db.identityChanges.reject(change), isFalse);
    expect(await read(peer, CypherKeyType.identity), other);
    await db.dao.deleteByIdAndType(peer, CypherKeyType.identity);
    expect(await db.identityChanges.accept(change), isFalse);
    expect(await read(peer, CypherKeyType.session), session);
    expect(await db.identityChanges.get(peer), isNotNull);
  });

  test('local identity rotation invalidates decisions without hiding them', () async {
    final IdentityChange change = await observe();
    await put('__local__', CypherKeyType.identity, generateIdentityKeyPair().serialize());
    expect(await db.identityChanges.accept(change), isFalse);
    expect(await db.identityChanges.reject(change), isFalse);
    expect((await db.identityChanges.get(peer))!.revision, change.revision);
    final IdentityChange refreshed = await observe();
    expect(refreshed.revision, isNot(change.revision));
    expect(await db.identityChanges.accept(change), isFalse);
    expect(await db.identityChanges.accept(refreshed), isTrue);
  });

  test('separate account database refuses another account snapshot even with identical keys', () async {
    final SignalKeyDatabase other = await SignalKeyDatabase.open('${directory.path}/other-account.db');
    try {
      await put('__local__', CypherKeyType.identity, local.serialize(), database: other);
      await put(peer, CypherKeyType.identity, trusted.serialize(), database: other);
      final IdentityChange first = await observe();
      final IdentityChange second = (await other.identityChanges.observe(peer, candidate))!;
      expect(second.revision, isNot(first.revision));
      expect(await other.identityChanges.accept(first), isFalse);
      expect(await db.identityChanges.accept(second), isFalse);
      expect(await other.identityChanges.accept(second), isTrue);
      expect(await read(peer, CypherKeyType.identity), trusted.serialize());
    } finally {
      await other.close();
    }
  });

  test('concurrent database handles deduplicate observations and serialize conflicting decisions', () async {
    final SignalKeyDatabase second = await SignalKeyDatabase.open('${directory.path}/keys.db');
    try {
      final List<IdentityChange?> changes = await Future.wait(<Future<IdentityChange?>>[
        db.identityChanges.observe(peer, candidate),
        second.identityChanges.observe(peer, candidate),
      ]);
      expect(changes[0]!.revision, changes[1]!.revision);
      final List<bool> results = await Future.wait(<Future<bool>>[
        db.identityChanges.accept(changes[0]!),
        second.identityChanges.reject(changes[1]!),
      ]);
      expect(results.where((bool value) => value).length, 1);
      if (results[0]) {
        expect(await read(peer, CypherKeyType.identity), candidate.serialize());
        expect(await read(peer, CypherKeyType.session), isNull);
        expect(await db.identityChanges.get(peer), isNull);
      } else {
        expect(await read(peer, CypherKeyType.identity), trusted.serialize());
        expect(await read(peer, CypherKeyType.session), session);
        expect((await db.identityChanges.get(peer))!.status, IdentityChangeStatus.rejected);
      }
    } finally {
      await second.close();
    }
  });

  test('failure deleting a session rolls back the identity update and pending decision', () async {
    final IdentityChange change = await observe();
    await db.connection.execute('''
      CREATE TRIGGER fail_session_delete BEFORE DELETE ON CypherKey
      WHEN OLD.type = 'SESSION'
      BEGIN SELECT RAISE(ABORT, 'injected storage failure'); END
    ''');
    await expectLater(
      db.identityChanges.accept(change),
      throwsA(
        isA<SqliteException>()
            .having((SqliteException error) => error.resultCode, 'result code', 19)
            .having((SqliteException error) => error.message, 'message', 'Identity decision storage operation failed')
            .having((SqliteException error) => error.causingStatement, 'statement', isNull)
            .having((SqliteException error) => error.parametersToStatement, 'parameters', isNull),
      ),
    );
    expect(await read(peer, CypherKeyType.identity), trusted.serialize());
    expect(await read(peer, CypherKeyType.session), session);
    expect((await db.identityChanges.get(peer))!.revision, change.revision);
    await db.connection.execute('DROP TRIGGER fail_session_delete');
    expect(await db.identityChanges.accept(change), isTrue);
  });

  test('wipe clears decisions; restoring the same keys never revives an old approval', () async {
    final IdentityChange old = await observe();
    await db.dao.deleteAll();
    expect(await db.identityChanges.get(peer), isNull);
    expect(await db.identityChanges.accept(old), isFalse);
    await put('__local__', CypherKeyType.identity, local.serialize());
    await put(peer, CypherKeyType.identity, trusted.serialize());
    final IdentityChange fresh = await observe();
    expect(fresh.revision, isNot(old.revision));
    expect(await db.identityChanges.accept(old), isFalse);
  });

  test('missing identities and reserved addresses fail closed', () async {
    await expectLater(db.identityChanges.observe(sibling, candidate), throwsStateError);
    expect(() => db.identityChanges.observe('__local__', candidate), throwsArgumentError);
    expect(() => db.identityChanges.get(''), throwsArgumentError);
    await db.dao.deleteByIdAndType('__local__', CypherKeyType.identity);
    await expectLater(db.identityChanges.observe(peer, candidate), throwsStateError);
    expect(await read(peer, CypherKeyType.identity), trusted.serialize());
    expect(await db.identityChanges.get(peer), isNull);
  });

  test('corrupt or future decision records fail closed with redacted diagnostics', () async {
    final IdentityChange change = await observe();
    final Map<String, dynamic> valid = jsonDecode(utf8.decode((await read(peer, CypherKeyType.identityDecision))!)) as Map<String, dynamic>;
    final List<Object> corrupt = <Object>[
      'private-diagnostic-marker',
      <String, dynamic>{...valid, 'version': 2},
      <String, dynamic>{...valid, 'version': 1.0},
      <String, dynamic>{...valid, 'peerId': sibling},
      <String, dynamic>{...valid, 'status': 'accepted'},
      <String, dynamic>{...valid, 'revision': '!'},
      <String, dynamic>{
        ...valid,
        'candidate': base64Encode(<int>[1, 2]),
      },
    ];
    for (final Object value in corrupt) {
      await put(peer, CypherKeyType.identityDecision, Uint8List.fromList(utf8.encode(jsonEncode(value))));
      final Matcher redacted = throwsA(
        isA<FormatException>()
            .having((FormatException error) => error.message, 'message', 'Invalid identity decision record')
            .having((FormatException error) => error.source, 'source', isNull),
      );
      await expectLater(db.identityChanges.get(peer), redacted);
      await expectLater(db.identityChanges.observe(peer, trusted), redacted);
      await expectLater(db.identityChanges.accept(change), redacted);
      expect(await read(peer, CypherKeyType.identity), trusted.serialize());
      expect(await read(peer, CypherKeyType.session), session);
    }
  });

  test('snapshots copy public keys, forbid mutation, and omit identifiers from diagnostics', () {
    final Uint8List bytes = candidate.serialize();
    final IdentityChange change = IdentityChange(
      peerId: peer,
      revision: 'diagnostic-revision',
      status: IdentityChangeStatus.pending,
      localIdentityKey: bytes,
      trustedIdentityKey: bytes,
      candidateIdentityKey: bytes,
    );
    final Uint8List original = Uint8List.fromList(bytes);
    bytes[0] = 0;
    expect(change.candidateIdentityKey, original);
    for (final Uint8List key in <Uint8List>[change.localIdentityKey, change.trustedIdentityKey, change.candidateIdentityKey]) {
      expect(() => key[0] = 0, throwsUnsupportedError);
    }
    expect(change.toString(), 'IdentityChange(status: pending)');
  });
}
