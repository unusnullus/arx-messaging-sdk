import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

void main() {
  group('SecureMessengerLogConfig', () {
    group('default constructor', () {
      test('all fields are null by default', () {
        const SecureMessengerLogConfig config = SecureMessengerLogConfig();
        expect(config.codec, isNull);
        expect(config.encryption, isNull);
        expect(config.decryption, isNull);
        expect(config.keyManager, isNull);
        expect(config.keyDatabase, isNull);
        expect(config.registration, isNull);
        expect(config.preKeys, isNull);
        expect(config.session, isNull);
        expect(config.fileCrypto, isNull);
        expect(config.messenger, isNull);
        expect(config.commPipeInbound, isNull);
        expect(config.commPipeOutbound, isNull);
        expect(config.eventStore, isNull);
      });
    });

    group('allCrypto factory', () {
      test('sets all crypto components, leaves comm_pipe components null', () {
        final SecureMessengerLogConfig config = SecureMessengerLogConfig.allCrypto(onLog: (LogLevel level, String message) {});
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
        expect(config.commPipeInbound, isNull);
        expect(config.commPipeOutbound, isNull);
        expect(config.eventStore, isNull);
      });

      test('resolved callbacks apply maxLevel filtering', () {
        final List<String> captured = <String>[];
        final SecureMessengerLogConfig config = SecureMessengerLogConfig.allCrypto(
          maxLevel: LogLevel.warn,
          onLog: (LogLevel level, String message) => captured.add(message),
        );

        config.codec!.resolve()!(LogLevel.debug, 'suppressed');
        config.codec!.resolve()!(LogLevel.warn, 'passed');
        expect(captured, <String>['passed']);
      });
    });

    group('uniform factory', () {
      test('sets all 13 components', () {
        final SecureMessengerLogConfig config = SecureMessengerLogConfig.uniform(onLog: (LogLevel level, String message) {});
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

      test('all components share the same callback', () {
        final List<String> captured = <String>[];
        final SecureMessengerLogConfig config = SecureMessengerLogConfig.uniform(
          onLog: (LogLevel level, String message) => captured.add(message),
        );

        config.codec!.resolve()!(LogLevel.info, 'from codec');
        config.commPipeInbound!.resolve()!(LogLevel.info, 'from inbound');
        config.eventStore!.resolve()!(LogLevel.info, 'from store');
        expect(captured, <String>['from codec', 'from inbound', 'from store']);
      });

      test('uniform with maxLevel filters all components equally', () {
        final List<String> captured = <String>[];
        final SecureMessengerLogConfig config = SecureMessengerLogConfig.uniform(
          maxLevel: LogLevel.error,
          onLog: (LogLevel level, String message) => captured.add(message),
        );

        config.codec!.resolve()!(LogLevel.warn, 'suppressed');
        config.eventStore!.resolve()!(LogLevel.error, 'passed');
        expect(captured, <String>['passed']);
      });
    });

    group('individual component override', () {
      test('can set single component with different level', () {
        final List<String> captured = <String>[];
        void log(LogLevel level, String message) => captured.add(message);

        final SecureMessengerLogConfig config = SecureMessengerLogConfig(
          codec: ComponentLogConfig(maxLevel: LogLevel.debug, onLog: log),
          encryption: ComponentLogConfig(maxLevel: LogLevel.error, onLog: log),
        );

        config.codec!.resolve()!(LogLevel.debug, 'codec debug');
        config.encryption!.resolve()!(LogLevel.debug, 'encryption debug suppressed');
        config.encryption!.resolve()!(LogLevel.error, 'encryption error');

        expect(captured, <String>['codec debug', 'encryption error']);
      });
    });
  });
}
