import 'dart:typed_data';

import 'package:signal_crypto/src/persistence/cypher_key_dao.dart';
import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:signal_crypto/src/persistence/signal_key_activity_watch.dart';
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

void main() {
  late SignalKeyDatabase db;
  late CypherKeyDao dao;

  setUp(() async {
    db = await openTestDatabase();
    dao = db.dao;
  });

  tearDown(() async {
    SignalKeyActivityWatch.disarm();
    await db.close();
  });

  group('SignalKeyActivityWatch', () {
    test('counts nothing while disarmed', () async {
      await dao.insert(CypherKeyEntity(id: '1', type: CypherKeyType.preKey, key: Uint8List.fromList(<int>[1])));
      await dao.selectByType(CypherKeyType.preKey);

      expect(SignalKeyActivityWatch.isArmed, isFalse);
      expect(SignalKeyActivityWatch.disarm(), (operations: 0, writes: 0));
    });

    test('names the first operation and the first write once each', () async {
      final List<String> firstOperations = <String>[];
      final List<String> firstWrites = <String>[];
      SignalKeyActivityWatch.arm(onFirstOperation: firstOperations.add, onFirstWrite: firstWrites.add);

      await dao.selectByIdAndType('s', CypherKeyType.session);
      await dao.insert(CypherKeyEntity(id: 's', type: CypherKeyType.session, key: Uint8List.fromList(<int>[1])));
      await dao.countPreKeys();
      await dao.deleteById('s');

      expect(firstOperations, <String>['selectByIdAndType']);
      expect(firstWrites, <String>['insert']);
      expect(SignalKeyActivityWatch.current, (operations: 4, writes: 2, firstOperation: 'selectByIdAndType'));
      expect(SignalKeyActivityWatch.disarm(), (operations: 4, writes: 2));
      expect(SignalKeyActivityWatch.isArmed, isFalse);
    });

    test('a protocol transaction counts as a write before it takes the lock', () async {
      final List<String> firstWrites = <String>[];
      SignalKeyActivityWatch.arm(onFirstOperation: (_) {}, onFirstWrite: firstWrites.add);

      await dao.runTransaction(() => dao.selectByType(CypherKeyType.preKey));

      expect(firstWrites, <String>['runTransaction']);
    });

    test('a throwing callback does not fail the operation', () async {
      SignalKeyActivityWatch.arm(onFirstOperation: (_) => throw StateError('beacon'), onFirstWrite: (_) => throw StateError('beacon'));

      await dao.insert(CypherKeyEntity(id: '2', type: CypherKeyType.preKey, key: Uint8List.fromList(<int>[2])));

      expect((await dao.selectByIdAndType('2', CypherKeyType.preKey)).length, 1);
      expect(SignalKeyActivityWatch.current.writes, 1);
    });

    test('re-arming starts a fresh window', () async {
      SignalKeyActivityWatch.arm(onFirstOperation: (_) {}, onFirstWrite: (_) {});
      await dao.countPreKeys();
      final List<String> firstOperations = <String>[];
      SignalKeyActivityWatch.arm(onFirstOperation: firstOperations.add, onFirstWrite: (_) {});
      await dao.selectLastPreKeyId();

      expect(firstOperations, <String>['selectLastPreKeyId']);
      expect(SignalKeyActivityWatch.disarm(), (operations: 1, writes: 0));
    });
  });
}
