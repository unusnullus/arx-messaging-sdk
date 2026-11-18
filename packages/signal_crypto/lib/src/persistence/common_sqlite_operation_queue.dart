import 'dart:async';

import 'package:sqlite3/common.dart' show CommonDatabase;

/// One isolate-local FIFO for each browser SQLite connection. The owner must
/// keep its persistence barrier inside [run], and await [stop] before disposing
/// the connection or releasing namespace ownership. This is serialization,
/// not a SQL transaction or a durability guarantee by itself.
///
/// Acquire any peer mutex BEFORE entering this queue. Callbacks must not acquire
/// peer locks, call another queued store method, perform network I/O, or detach
/// database work. Raw CommonDatabase calls bypass this boundary.
final class CommonSqliteOperationQueue {
  CommonSqliteOperationQueue._();

  factory CommonSqliteOperationQueue.forDatabase(CommonDatabase database) => _queues[database] ??= CommonSqliteOperationQueue._();

  static final Expando<CommonSqliteOperationQueue> _queues = Expando<CommonSqliteOperationQueue>();
  final Object _scopeKey = Object();
  Future<void> _tail = Future<void>.value();
  bool _stopped = false;
  bool _failed = false;

  /// Runs only after all earlier admitted work, including its flush, settles.
  /// Ordinary errors affect only their caller. After an explicit [fail], no
  /// waiting callback starts and an active callback cannot return success.
  Future<T> run<T>(FutureOr<T> Function() operation) {
    checkNotInOperation();
    if (_failed) {
      return Future<T>.error(StateError('Signal storage has failed'));
    }
    if (_stopped) {
      return Future<T>.error(StateError('Signal storage is closing'));
    }
    final Future<T> result = _tail.then(
      (_) => runZoned(() async {
        checkNotFailed();
        final T value = await operation();
        checkNotFailed();
        return value;
      }, zoneValues: <Object, Object>{_scopeKey: true}),
    );
    _tail = result.then<void>((_) {}, onError: (Object _, StackTrace _) {});
    return result;
  }

  /// Irreversibly rejects work on this connection after uncertain persistence.
  /// Unlike [stop], this may be called inside an operation and skips callbacks
  /// already waiting. It never waits for itself or disposes the database.
  ///
  /// An active callback is NOT cancelled: its owner must cease database work
  /// and side effects, propagate the failure, and drain via [stop] from outside
  /// before disposal. Its original error is preserved; a late successful result
  /// is rejected. Raw SQL and other connections remain outside this boundary.
  /// Owners must also notify the host's storage-failure lifecycle. This is an
  /// opt-in recovery primitive, not a change to legacy receive flush policy.
  void fail() => _failed = true;

  /// Synchronous fence for an active owner immediately before SQL or output.
  /// Does not grant queue ownership or cancel work; callers still own both.
  void checkNotFailed() {
    if (_failed) throw StateError('Signal storage has failed');
  }

  /// Closes admission immediately, then drains already admitted work. Repeated
  /// calls await the same drain. A scope cannot stop its own queue (deadlock),
  /// and an escaped callback cannot enqueue fresh work after its parent ends.
  /// After [fail], drains the active callback and rejected waiting operations;
  /// it never clears failure or starts a skipped callback.
  Future<void> stop() {
    checkNotInOperation();
    _stopped = true;
    return _tail;
  }

  /// Call before acquiring a peer mutex, so reentry cannot deadlock before
  /// reaching [run]. Also rejects callbacks escaped from an earlier scope.
  void checkNotInOperation() {
    if (Zone.current[_scopeKey] != null) {
      throw StateError('Nested or escaped Signal storage operation');
    }
  }
}
