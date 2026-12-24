/// Takes the host's account lease. Returns its release callback, or `null`
/// when the lease is held elsewhere.
typedef SignalStoreLease = Future<Future<void> Function()?> Function();

/// Outcomes of `SignalStoreMigrator.migrate` that are not errors.
enum SignalStoreMigrationResult {
  /// The plaintext store was converted and the base file retired.
  converted,

  /// The store was already encrypted and opens with this key; the base file is
  /// retired now if it was not before.
  alreadyEncrypted,

  /// There is no store to convert.
  noStore,

  /// The lease was not available. Nothing was touched.
  leaseUnavailable,

  /// The budget ran out or the host cancelled before the commit point. The
  /// plaintext store is as before.
  outOfTime,
}

/// Points of a conversion at which a test can stop the process.
enum SignalStoreMigrationStep { started, writersHeld, exported, verified, fenced, checkpointed, renamed, reopened, retired }
