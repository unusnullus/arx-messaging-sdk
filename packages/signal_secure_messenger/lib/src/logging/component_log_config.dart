import 'package:pipe_log/pipe_log.dart';

/// Per-component logging configuration.
///
/// Each loggable component in [SecureMessengerLogConfig] gets its own
/// [ComponentLogConfig] slot. When [onLog] is `null` the component is
/// silent. When [maxLevel] is `null` all messages are forwarded.
class ComponentLogConfig {
  /// Maximum log level. Messages below this severity are suppressed.
  /// `null` means "forward everything to [onLog]".
  final LogLevel? maxLevel;

  /// Log callback. When `null`, this component is silent.
  final LogFn? onLog;

  const ComponentLogConfig({this.maxLevel, this.onLog});

  /// Resolve into an effective [LogFn] that applies level filtering.
  ///
  /// Returns `null` when [onLog] is `null` (component stays silent).
  /// When [maxLevel] is `null` the callback is returned as-is (no filtering).
  LogFn? resolve() {
    final LogFn? callback = onLog;
    if (callback == null) return null;
    final LogLevel? threshold = maxLevel;
    if (threshold == null) return callback;
    return (LogLevel level, String message) {
      if (level.satisfies(threshold)) {
        callback(level, message);
      }
    };
  }
}
