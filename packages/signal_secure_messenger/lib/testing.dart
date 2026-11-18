/// Test entry point for signal_secure_messenger.
///
/// Currently re-exports the public API only — this package publishes no
/// fakes. Tests needing crypto doubles import
/// `package:signal_crypto/testing.dart` (in-memory Signal stores).
library;

// Re-export public API so tests need only one import
export 'signal_secure_messenger.dart';
