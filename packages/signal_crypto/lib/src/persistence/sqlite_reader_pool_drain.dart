import 'dart:async';

/// Outcome of [drainSqliteReaderPool].
class ReaderPoolDrainOutcome {
  /// `true` when all [maxReaders] locks were held at
  /// once — no in-flight read was running at that instant.
  final bool drained;

  /// Wall time spent waiting for the locks (or until timeout).
  final int elapsedMs;

  /// How many read locks the drain asked for, i.e. the pool's `maxReaders`.
  final int readersRequested;

  /// How many of [readersRequested] were actually held when the drain
  /// returned. Equal to [readersRequested] exactly when [drained] is true.
  ///
  /// PRD-283 §10.1 — `drained: false` alone cannot tell "one slow reader"
  /// from "the whole pool is wedged", and that distinction decides whether a
  /// residual `0xdead10cc` is worth taking Phase 3.2 (close/reopen) for. A
  /// timeout with `readersAcquired == readersRequested - 1` is one statement
  /// running long; `readersAcquired == 0` is a pool that never yielded at all.
  final int readersAcquired;

  const ReaderPoolDrainOutcome({
    required this.drained,
    required this.elapsedMs,
    required this.readersRequested,
    required this.readersAcquired,
  });
}

/// Captures every [maxReaders] read-lock simultaneously, then releases them.
///
/// A [withReadLock] callback that issues no SQL does not open a read
/// transaction, so this is a Dart-level gate over the pool queue — it takes
/// no file lock. Callers must launch the [maxReaders] captures from the
/// *outer* zone (not nested inside an existing `readLock`) or the pool
/// throws `LockError`.
///
/// Held locks are always released before return, including on timeout.
Future<ReaderPoolDrainOutcome> drainSqliteReaderPool({
  required int maxReaders,
  required Future<void> Function(Future<void> Function() body) withReadLock,
  Duration timeout = const Duration(milliseconds: 800),
}) async {
  final Stopwatch watch = Stopwatch()..start();
  if (maxReaders <= 0) {
    watch.stop();
    return ReaderPoolDrainOutcome(drained: true, elapsedMs: watch.elapsedMilliseconds, readersRequested: 0, readersAcquired: 0);
  }

  final List<Completer<void>> acquired = List<Completer<void>>.generate(maxReaders, (_) => Completer<void>());
  final Completer<void> release = Completer<void>();

  final List<Future<void>> holders = <Future<void>>[
    for (int i = 0; i < maxReaders; i++)
      withReadLock(() async {
        final Completer<void> done = acquired[i];
        if (!done.isCompleted) {
          done.complete();
        }
        await release.future;
      }),
  ];

  bool drained = false;
  try {
    await Future.wait(acquired.map((Completer<void> c) => c.future)).timeout(timeout);
    drained = true;
  } on TimeoutException {
    drained = false;
  } finally {
    if (!release.isCompleted) {
      release.complete();
    }
    // Wait only for holders that already acquired — those still queued
    // must not pin the pause path. They will acquire later, see [release]
    // already complete, and drop immediately.
    final List<Future<void>> acquiredHolders = <Future<void>>[
      for (int i = 0; i < maxReaders; i++)
        if (acquired[i].isCompleted) holders[i],
    ];
    try {
      await Future.wait(acquiredHolders);
    } catch (_) {
      // A holder that threw after acquire must not block the lifecycle path.
    }
  }
  watch.stop();
  return ReaderPoolDrainOutcome(
    drained: drained,
    elapsedMs: watch.elapsedMilliseconds,
    readersRequested: maxReaders,
    readersAcquired: acquired.where((Completer<void> c) => c.isCompleted).length,
  );
}
