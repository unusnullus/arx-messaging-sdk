import 'dart:async';

/// A lightweight per-key async mutex: async operations submitted for the SAME
/// key run strictly one-at-a-time (FIFO); operations for DIFFERENT keys run
/// fully concurrently.
///
/// S3 (comm-loss audit 2026-08-08) — the pairwise Signal encrypt and decrypt
/// paths each do an independent load → ratchet-mutate → store on the same
/// [SessionRecord], with `await`s in between. A concurrent outbound encode and
/// inbound decode for the SAME peer can interleave
/// (`load(A) … load(B) … store(B) … store(A)`) and lose a ratchet advance —
/// a silent ratchet desync (the "SignalMessage MAC-fails on a present session"
/// symptom). Serializing the two on a per-peer key removes that race.
///
/// AM-3210 — all local session mutations and native identity decisions share
/// this lock; prekey network fetch remains outside. A public operation acquires
/// it once, then calls raw store/cipher methods, never another locking service.
/// It is non-reentrant. Different persisted peer names can proceed concurrently
/// until a native store transaction serializes writers on the same database.
class PerKeyMutex {
  /// Tail of the FIFO chain per key. Absent when no operation is in flight for
  /// that key (the entry self-removes, so the map stays bounded by the number
  /// of peers with an in-flight op, not the number of peers ever seen).
  final Map<String, Future<void>> _tails = <String, Future<void>>{};
  final Object _guardKey = Object();

  /// Runs [action] with exclusive access for [key]. Same-key callers are
  /// serialized in submission order; the returned future completes with
  /// [action]'s result (or error). A failing [action] never blocks the next
  /// waiter — its error is delivered only to its own caller.
  Future<T> run<T>(String key, Future<T> Function() action) async {
    checkNotInGuardedOperation();
    final Future<void> previous = _tails[key] ?? Future<void>.value();
    final Completer<void> release = Completer<void>();
    _tails[key] = release.future;
    try {
      // `previous` is always a prior holder's `release.future`, completed
      // (never with an error) in that holder's `finally`, so this never throws.
      await previous;
      return await action();
    } finally {
      release.complete();
      // If no later caller chained onto us, drop the entry so the map does not
      // grow without bound.
      if (identical(_tails[key], release.future)) {
        _tails.remove(key);
      }
    }
  }

  /// Opt-in preparation scope: descendants cannot acquire ANY peer lock on
  /// this mutex, even after this operation ends. Catching a nested refusal
  /// poisons the scope. Call `checkCurrent` before committing staged writes.
  /// Ordinary callers outside this zone retain the existing FIFO behavior.
  Future<T> runGuarded<T>(String key, Future<T> Function(void Function() checkCurrent) action) {
    return run(key, () async {
      final _PeerOperationGuard guard = _PeerOperationGuard();
      try {
        return await runZoned(() async {
          final T result = await action(guard.checkCurrent);
          guard.checkCurrent();
          return result;
        }, zoneValues: <Object, Object>{_guardKey: guard});
      } finally {
        guard.active = false;
      }
    });
  }

  /// For services with earlier preflight checks: poison a prepared receive
  /// before another guard can throw a catchable error and hide the reentry.
  void checkNotInGuardedOperation() {
    final _PeerOperationGuard? inherited = Zone.current[_guardKey] as _PeerOperationGuard?;
    if (inherited != null) inherited.rejectNested();
  }

  /// Whether any operation is currently in flight (or queued) for [key].
  /// Exposed for tests.
  bool isBusy(String key) => _tails.containsKey(key);
}

final class _PeerOperationGuard {
  bool active = true;
  bool poisoned = false;

  Never rejectNested() {
    poisoned = true;
    throw StateError('Nested or expired prepared Signal operation');
  }

  void checkCurrent() {
    if (!active || poisoned) throw StateError('Prepared Signal operation is no longer current');
  }
}

/// Isolate-local mutex shared by protocol services and native identity decisions.
/// Keys MUST be the exact persisted peer name (`address.getName()`), without
/// the numeric Signal device ID: native SQLite stores alias those numeric IDs.
/// Different installation tokens are already encoded in different peer names.
///
/// Stores/accounts with an equal peer name conservatively serialize in this
/// isolate; they still read/write their own databases. Separate isolates,
/// native extensions, and direct raw-store/SessionCipher callers do not share
/// this lock. Native protocol services additionally use a SQLite transaction
/// (AM-3224); browser and arbitrary raw cipher callers have no such guarantee.
/// This mutex is not a transaction or a trust policy and does not prevent later
/// operations from using legacy auto-accept.
final PerKeyMutex sessionCryptoMutex = PerKeyMutex();
