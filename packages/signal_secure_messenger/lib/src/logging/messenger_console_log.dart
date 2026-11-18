import 'package:pipe_log/pipe_log.dart';

import 'component_log_config.dart';
import 'secure_messenger_log_config.dart';
import 'stdout_long_write.dart';

/// Build a [SecureMessengerLogConfig] that writes all components to stdout
/// with per-layer level thresholds.
///
/// ```dart
/// final config = SecureMessengerConfig(
///   logConfig: defaultConsoleLogConfig(
///     logTag: 'test-alice',
///     cryptoMaxLevel: LogLevel.debug,
///     commPipeMaxLevel: LogLevel.info,
///   ),
/// );
/// ```
SecureMessengerLogConfig defaultConsoleLogConfig({
  String logTag = 'SecureMessenger',
  LogLevel cryptoMaxLevel = LogLevel.info,
  LogLevel commPipeMaxLevel = LogLevel.info,
}) {
  ComponentLogConfig makeCrypto(String component) {
    return ComponentLogConfig(
      maxLevel: cryptoMaxLevel,
      onLog: (LogLevel level, String message) {
        stdoutWritelnLong('[$logTag][$component][${level.name}] $message');
      },
    );
  }

  ComponentLogConfig makePipe(String component) {
    return ComponentLogConfig(
      maxLevel: commPipeMaxLevel,
      onLog: (LogLevel level, String message) {
        stdoutWritelnLong('[$logTag][$component][${level.name}] $message');
      },
    );
  }

  return SecureMessengerLogConfig(
    codec: makeCrypto('codec'),
    encryption: makeCrypto('encrypt'),
    decryption: makeCrypto('decrypt'),
    keyManager: makeCrypto('keyMgr'),
    keyDatabase: makeCrypto('keyDb'),
    registration: makeCrypto('reg'),
    preKeys: makeCrypto('preKeys'),
    session: makeCrypto('session'),
    fileCrypto: makeCrypto('fileCrypto'),
    messenger: makeCrypto('messenger'),
    commPipeInbound: makePipe('inbound'),
    commPipeOutbound: makePipe('outbound'),
    eventStore: makePipe('store'),
  );
}
