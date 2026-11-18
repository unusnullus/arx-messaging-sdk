/// Redacted recovery categories for the one-time legacy Signal import.
enum LegacySignalImportFailure { invalidSource, destinationInUse, sourceChanged, storage }

/// Never retains SQL, identifiers, key bytes, digests or an underlying cause.
class LegacySignalImportException implements Exception {
  final LegacySignalImportFailure reason;

  const LegacySignalImportException(this.reason);

  @override
  String toString() => 'LegacySignalImportException(${reason.name})';
}
