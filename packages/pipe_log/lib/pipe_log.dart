/// Unified log level and callback type shared by `comm_pipe`,
/// `signal_crypto`, and `signal_secure_messenger`.
library;

/// Structured log severity for optional diagnostics callbacks.
///
/// Values are ordered from least to most severe. Use [satisfies] to
/// check whether a message meets a minimum severity threshold.
enum LogLevel {
  debug,
  info,
  warn,
  error,
  fault;

  /// Returns `true` when this level is at or above [threshold].
  bool satisfies(LogLevel threshold) => index >= threshold.index;
}

/// Standard logging callback signature used by all communication packages.
///
/// Wire to `debugPrint`, `Logger`, Crashlytics, etc. Never log raw key
/// material or full message payloads.
typedef LogFn = void Function(LogLevel level, String message);
