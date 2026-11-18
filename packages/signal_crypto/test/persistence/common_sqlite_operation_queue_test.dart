import 'dart:async';

import 'package:signal_crypto/signal_crypto_messaging.dart' show CommonSqliteOperationQueue;
import 'package:sqlite3/sqlite3.dart';
import 'package:test/test.dart';

void main() {
  late Database db;
  late CommonSqliteOperationQueue queue;
  setUp(() {
    db = sqlite3.openInMemory();
    queue = CommonSqliteOperationQueue.forDatabase(db);
  });
  tearDown(() => db.dispose());

  test('same connection shares FIFO through errors; another connection progresses', () async {
    final Database other = sqlite3.openInMemory();
    addTearDown(other.dispose);
    expect(CommonSqliteOperationQueue.forDatabase(db), same(queue));
    final Completer<void> entered = Completer<void>();
    final Completer<void> release = Completer<void>();
    addTearDown(() {
      if (!release.isCompleted) release.complete();
    });
    final List<int> order = <int>[];
    final Future<void> first = queue.run(() async {
      order.add(1);
      entered.complete();
      await release.future;
      throw StateError('refused');
    });
    final Future<void> failed = expectLater(first, throwsStateError);
    await entered.future;
    final Future<void> second = queue.run(() => order.add(2));
    await CommonSqliteOperationQueue.forDatabase(other).run(() => order.add(3));
    expect(order, <int>[1, 3]);
    release.complete();
    await failed;
    await second;
    expect(order, <int>[1, 3, 2]);
  });

  test('stop closes admission immediately and drains already admitted work', () async {
    final Completer<void> release = Completer<void>();
    addTearDown(() {
      if (!release.isCompleted) release.complete();
    });
    final Completer<void> entered = Completer<void>();
    final List<int> order = <int>[];
    final Future<void> first = queue.run(() async {
      entered.complete();
      await release.future;
      order.add(1);
    });
    await entered.future;
    final Future<void> second = queue.run(() => order.add(2));
    bool stopped = false;
    final Future<void> stopping = queue.stop().then((_) => stopped = true);
    await expectLater(queue.run(() => order.add(3)), throwsStateError);
    expect(stopped, isFalse);
    release.complete();
    await Future.wait(<Future<void>>[first, second, stopping, queue.stop()]);
    expect(order, <int>[1, 2]);
  });

  test('nested calls, self-drain and escaped callbacks fail instead of deadlocking', () async {
    late Future<void> Function() escaped;
    await queue.run(() {
      expect(() => queue.run(() {}), throwsStateError);
      expect(queue.stop, throwsStateError);
      escaped = Zone.current.bindCallback(() async => queue.run(() {}));
    });
    await expectLater(escaped(), throwsStateError);
    expect(await queue.run(() => 7), 7, reason: 'the rejected nesting did not poison admission');
  });

  test('failure before execution skips admitted work and rejects later admission', () async {
    int calls = 0;
    final Future<void> rejected = expectLater(queue.run(() => calls++), throwsStateError);
    queue.fail();
    queue.fail();
    await expectLater(queue.run(() => calls++), throwsStateError);
    await rejected;
    await queue.stop();
    expect(calls, 0);
    final Database other = sqlite3.openInMemory();
    addTearDown(other.dispose);
    expect(await CommonSqliteOperationQueue.forDatabase(other).run(() => 7), 7);
  });

  for (final bool whileStopping in <bool>[false, true]) {
    test('failure inside an active operation suppresses success and drains${whileStopping ? ' an existing stop' : ''}', () async {
      final Completer<void> entered = Completer<void>();
      final Completer<void> release = Completer<void>();
      addTearDown(() {
        if (!release.isCompleted) release.complete();
      });
      final List<String> order = <String>[];
      final Future<void> rejected = expectLater(
        queue.run(() async {
          entered.complete();
          await release.future;
          queue.fail();
          order.add('active ended');
          return 'must not escape';
        }),
        throwsStateError,
      );
      await entered.future;
      final Future<void> skipped = expectLater(queue.run(() => order.add('waiting ran')), throwsStateError);
      bool drained = false;
      final Future<void>? stopping = whileStopping ? queue.stop().then((_) => drained = true) : null;
      expect(drained, isFalse);
      release.complete();
      await Future.wait(<Future<void>>[rejected, skipped]);
      await (stopping ?? queue.stop());
      expect(order, <String>['active ended']);
      await expectLater(queue.run(() => order.add('late ran')), throwsStateError);
      await queue.stop();
      expect(order, <String>['active ended']);
    });
  }

  test('external failure cannot cancel active work; stop waits and its late success is refused', () async {
    final Completer<void> entered = Completer<void>();
    final Completer<void> release = Completer<void>();
    addTearDown(() {
      if (!release.isCompleted) release.complete();
    });
    bool finished = false;
    final Future<void> rejected = expectLater(
      queue.run(() async {
        entered.complete();
        await release.future;
        finished = true;
        return 1;
      }),
      throwsStateError,
    );
    await entered.future;
    queue.fail();
    bool drained = false;
    final Future<void> stopping = queue.stop().then((_) => drained = true);
    await Future<void>.value();
    expect((finished, drained), (false, false));
    release.complete();
    await Future.wait(<Future<void>>[rejected, stopping]);
    expect((finished, drained), (true, true));
  });

  test('active owner can synchronously fence SQL after direct queue failure', () async {
    bool sqlRan = false;
    await expectLater(
      queue.run(() {
        queue.checkNotFailed();
        queue.fail();
        queue.checkNotFailed();
        sqlRan = true;
      }),
      throwsStateError,
    );
    expect(sqlRan, isFalse);
    expect(queue.checkNotFailed, throwsStateError);
  });

  test('terminal failure preserves the active operation error and stack', () async {
    final StateError original = StateError('original persistence failure');
    final StackTrace trace = StackTrace.fromString('original persistence stack');
    final Future<void> checked = queue
        .run<void>(() {
          queue.fail();
          Error.throwWithStackTrace(original, trace);
        })
        .then<void>(
          (_) => fail('failure was lost'),
          onError: (Object error, StackTrace stack) {
            expect(error, same(original));
            expect(stack.toString(), trace.toString());
          },
        );
    final Future<void> skipped = expectLater(queue.run(() => fail('waiting callback ran')), throwsStateError);
    await Future.wait(<Future<void>>[checked, skipped, queue.stop()]);
  });
}
