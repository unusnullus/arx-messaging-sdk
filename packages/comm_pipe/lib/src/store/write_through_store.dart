/// AM-5689 — an event store that can put everything it has written onto the storage device. A commit alone may only have handed it to the
/// system.
abstract interface class WriteThroughEventStore {
  /// Returns once all writes before this call are there; throws when that failed.
  Future<void> writeThrough();
}
