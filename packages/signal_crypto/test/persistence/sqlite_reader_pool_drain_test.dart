import 'dart:async';

import 'package:signal_crypto/src/persistence/sqlite_reader_pool_drain.dart';
import 'package:test/test.dart';

void main() {
  group('drainSqliteReaderPool', () {
    test('reports drained when every lock is acquired', () async {
      int held = 0;
      int maxHeld = 0;
      final ReaderPoolDrainOutcome outcome = await drainSqliteReaderPool(
        maxReaders: 3,
        withReadLock: (Future<void> Function() body) async {
          held++;
          if (held > maxHeld) {
            maxHeld = held;
          }
          try {
            await body();
          } finally {
            held--;
          }
        },
      );
      expect(outcome.drained, isTrue);
      expect(maxHeld, 3);
      expect(held, 0);
      // PRD-283 §11 — a fully drained pool must report every lock acquired,
      // which is the precondition §10.1 makes for taking Phase 3.2.
      expect(outcome.readersRequested, 3);
      expect(outcome.readersAcquired, 3);
    });

    test('reports not drained on timeout and still releases locks', () async {
      int held = 0;
      final Completer<void> blockThird = Completer<void>();
      int calls = 0;
      final ReaderPoolDrainOutcome outcome = await drainSqliteReaderPool(
        maxReaders: 3,
        timeout: const Duration(milliseconds: 40),
        withReadLock: (Future<void> Function() body) async {
          final int n = ++calls;
          if (n == 3) {
            await blockThird.future;
          }
          held++;
          try {
            await body();
          } finally {
            held--;
          }
        },
      );
      expect(outcome.drained, isFalse);
      // PRD-283 §11 — exactly one of the three readers was blocked, so a
      // timeout must be reported as 2-of-3, not as an opaque failure. This is
      // the distinction between "one slow statement" and "wedged pool"; a
      // `drained: false` bool alone cannot make it.
      expect(outcome.readersRequested, 3);
      expect(outcome.readersAcquired, 2);
      blockThird.complete();
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(held, 0);
    });

    test('reports zero acquired when the pool never yields', () async {
      final Completer<void> never = Completer<void>();
      final ReaderPoolDrainOutcome outcome = await drainSqliteReaderPool(
        maxReaders: 2,
        timeout: const Duration(milliseconds: 40),
        withReadLock: (Future<void> Function() body) async {
          await never.future;
          await body();
        },
      );
      expect(outcome.drained, isFalse);
      expect(outcome.readersRequested, 2);
      // A wedged pool — no reader ever handed a lock back. Distinguishing this
      // from the 2-of-3 case above is the whole point of the counter: only
      // this shape says the residual is not an idle handle Phase 3.2 removes.
      expect(outcome.readersAcquired, 0);
      never.complete();
    });
  });
}
