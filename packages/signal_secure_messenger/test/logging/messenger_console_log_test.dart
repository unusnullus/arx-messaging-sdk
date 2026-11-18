import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

void main() {
  group('defaultConsoleLogConfig', () {
    test('returns a config with all 13 component slots populated', () {
      final SecureMessengerLogConfig config = defaultConsoleLogConfig();

      expect(config.codec, isNotNull);
      expect(config.encryption, isNotNull);
      expect(config.decryption, isNotNull);
      expect(config.keyManager, isNotNull);
      expect(config.keyDatabase, isNotNull);
      expect(config.registration, isNotNull);
      expect(config.preKeys, isNotNull);
      expect(config.session, isNotNull);
      expect(config.fileCrypto, isNotNull);
      expect(config.messenger, isNotNull);
      expect(config.commPipeInbound, isNotNull);
      expect(config.commPipeOutbound, isNotNull);
      expect(config.eventStore, isNotNull);
    });

    test('crypto slots receive cryptoMaxLevel', () {
      final SecureMessengerLogConfig config = defaultConsoleLogConfig(cryptoMaxLevel: LogLevel.debug, commPipeMaxLevel: LogLevel.warn);

      expect(config.codec!.maxLevel, equals(LogLevel.debug));
      expect(config.encryption!.maxLevel, equals(LogLevel.debug));
      expect(config.decryption!.maxLevel, equals(LogLevel.debug));
      expect(config.keyManager!.maxLevel, equals(LogLevel.debug));
      expect(config.keyDatabase!.maxLevel, equals(LogLevel.debug));
      expect(config.registration!.maxLevel, equals(LogLevel.debug));
      expect(config.preKeys!.maxLevel, equals(LogLevel.debug));
      expect(config.session!.maxLevel, equals(LogLevel.debug));
      expect(config.fileCrypto!.maxLevel, equals(LogLevel.debug));
      expect(config.messenger!.maxLevel, equals(LogLevel.debug));
    });

    test('comm-pipe slots receive commPipeMaxLevel independently of crypto', () {
      final SecureMessengerLogConfig config = defaultConsoleLogConfig(cryptoMaxLevel: LogLevel.debug, commPipeMaxLevel: LogLevel.warn);

      expect(config.commPipeInbound!.maxLevel, equals(LogLevel.warn));
      expect(config.commPipeOutbound!.maxLevel, equals(LogLevel.warn));
      expect(config.eventStore!.maxLevel, equals(LogLevel.warn));
    });

    test('default thresholds are info / info', () {
      final SecureMessengerLogConfig config = defaultConsoleLogConfig();

      expect(config.codec!.maxLevel, equals(LogLevel.info));
      expect(config.commPipeInbound!.maxLevel, equals(LogLevel.info));
    });

    test('every component slot exposes a non-null onLog (resolves to a callable LogFn)', () {
      // Pin: even though we cannot assert what the callback writes
      // (production code routes through `stdout.writeln` which Dart
      // does not let user code intercept without a subprocess — see
      // PRD-SSM-01 Risk 3), every slot must hand back a non-null
      // resolved callback so the per-component log lines are not
      // silently dropped.
      final SecureMessengerLogConfig config = defaultConsoleLogConfig();
      for (final ComponentLogConfig? slot in <ComponentLogConfig?>[
        config.codec,
        config.encryption,
        config.decryption,
        config.keyManager,
        config.keyDatabase,
        config.registration,
        config.preKeys,
        config.session,
        config.fileCrypto,
        config.messenger,
        config.commPipeInbound,
        config.commPipeOutbound,
        config.eventStore,
      ]) {
        expect(slot, isNotNull);
        expect(slot!.onLog, isNotNull);
        expect(slot.resolve(), isNotNull);
      }
    });

    test(
      'log line format is "[<logTag>][<component>][<level>] <msg>"',
      () {
        // Cannot intercept `stdout.writeln` without a subprocess, so
        // this format assertion is parked. See PRD-SSM-01 Risk 3 and
        // §Implementation Plan §4. The slot wiring + maxLevel
        // assertions above already pin every observable property.
      },
      skip: 'tracked in PRD-SSM-01: needs test seam (cannot intercept dart:io stdout in-process)',
    );
  });
}
