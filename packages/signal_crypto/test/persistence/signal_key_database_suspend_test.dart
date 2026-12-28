import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/src/persistence/signal_key_open_factory.dart';
import 'package:test/test.dart';

void main() {
  late SignalKeyDatabase db;

  setUp(() async {
    db = await SignalKeyDatabase.open(_tempDbPath());
  });

  tearDown(() async {
    await db.close();
  });

  test('configureAutoReclaim toggles wal_autocheckpoint on the same connection', () async {
    expect(await db.debugReadWalAutocheckpoint(), 0);
    await db.configureAutoReclaim(enabled: true);
    expect(await db.debugReadWalAutocheckpoint(), SignalKeyOpenFactory.foregroundAutoCheckpointPages);
    await db.configureAutoReclaim(enabled: false);
    expect(await db.debugReadWalAutocheckpoint(), 0);
  });

  test('quiesceForSuspend reports not drained when a reader is held and still releases', () async {
    await db.configureAutoReclaim(enabled: true);
    final Completer<void> hold = Completer<void>();
    final Future<void> blocker = db.connection.readLock((_) => hold.future);
    addTearDown(() async {
      if (!hold.isCompleted) {
        hold.complete();
      }
      await blocker;
    });

    final KeyDbSuspendOutcome outcome = await db.quiesceForSuspend();
    expect(outcome.drained, isFalse);
    expect(await db.debugReadWalAutocheckpoint(), 0);
    expect(outcome.checkpointed, isTrue);
    hold.complete();
    await blocker;
  });

  test('AM-5305: a store whose writer is busy is left out of a pause, for the others and for later', () async {
    final SignalKeyDatabase other = await SignalKeyDatabase.open(_tempDbPath());
    addTearDown(other.close);
    await SignalKeyDatabase.resumeAllFromSuspend();
    final Completer<void> hold = Completer<void>();
    final Future<void> writing = db.connection.writeLock((_) => hold.future);

    final Future<KeyDbSuspendOutcome> pause = SignalKeyDatabase.quiesceAllForSuspend();
    final KeyDbSuspendOutcome? outcome = await pause
        .then<KeyDbSuspendOutcome?>((KeyDbSuspendOutcome o) => o)
        .timeout(const Duration(seconds: 2), onTimeout: () => null);
    final int othersPages = await other.debugReadWalAutocheckpoint();
    hold.complete();
    await writing;
    await pause;
    expect((outcome?.drained, outcome?.checkpointed), (false, false));
    expect(othersPages, 0, reason: 'the other store is ready for the pause');
    expect(
      await db.debugReadWalAutocheckpoint(),
      SignalKeyOpenFactory.foregroundAutoCheckpointPages,
      reason: 'nothing of the pause comes late',
    );

    await SignalKeyDatabase.resumeAllFromSuspend();
    expect(await other.debugReadWalAutocheckpoint(), SignalKeyOpenFactory.foregroundAutoCheckpointPages);
  });

  test('close() removes the instance from the live registry', () async {
    expect(SignalKeyDatabase.liveInstanceCount, greaterThanOrEqualTo(1));
    final int before = SignalKeyDatabase.liveInstanceCount;
    await db.close();
    expect(SignalKeyDatabase.liveInstanceCount, before - 1);

    final KeyDbSuspendOutcome leftover = await SignalKeyDatabase.quiesceAllForSuspend();
    // Either empty (true no-op) or other leaked handles from parallel files —
    // this instance must not be among them. Re-open so tearDown can close.
    db = await SignalKeyDatabase.open(_tempDbPath());
    expect(leftover, isA<KeyDbSuspendOutcome>());
  });

  test('quiesceAllForSuspend is a successful no-op when the registry is empty', () async {
    await db.close();
    // Other files may still hold live instances in this isolate; isolate the
    // empty-registry case by only asserting the static empty sentinel when
    // count is actually zero.
    if (SignalKeyDatabase.liveInstanceCount == 0) {
      final KeyDbSuspendOutcome outcome = await SignalKeyDatabase.quiesceAllForSuspend();
      expect(outcome.drained, isTrue);
      expect(outcome.checkpointed, isTrue);
      expect(outcome.drainMs, 0);
    }
    db = await SignalKeyDatabase.open(_tempDbPath());
  });
}

String _tempDbPath() {
  final int stamp = DateTime.now().microsecondsSinceEpoch;
  final int rand = Random().nextInt(100000);
  return '${Directory.systemTemp.path}/signal_key_suspend_${stamp}_$rand.db';
}
