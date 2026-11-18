import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

void main() {
  group('ComponentLogConfig.resolve', () {
    test('returns null when onLog is null', () {
      const ComponentLogConfig config = ComponentLogConfig();
      expect(config.resolve(), isNull);
    });

    test('returns null when only maxLevel is set', () {
      const ComponentLogConfig config = ComponentLogConfig(maxLevel: LogLevel.warn);
      expect(config.resolve(), isNull);
    });

    test('returns callback as-is when maxLevel is null', () {
      final List<String> captured = <String>[];
      final ComponentLogConfig config = ComponentLogConfig(
        onLog: (LogLevel level, String message) => captured.add('${level.name}:$message'),
      );

      final LogFn? resolved = config.resolve();
      expect(resolved, isNotNull);

      resolved!(LogLevel.debug, 'a');
      resolved(LogLevel.error, 'b');
      expect(captured, <String>['debug:a', 'error:b']);
    });

    test('filters messages below maxLevel threshold', () {
      final List<String> captured = <String>[];
      final ComponentLogConfig config = ComponentLogConfig(
        maxLevel: LogLevel.warn,
        onLog: (LogLevel level, String message) => captured.add('${level.name}:$message'),
      );

      final LogFn? resolved = config.resolve();
      expect(resolved, isNotNull);

      resolved!(LogLevel.debug, 'too low');
      resolved(LogLevel.info, 'still too low');
      resolved(LogLevel.warn, 'passes');
      resolved(LogLevel.error, 'also passes');

      expect(captured, <String>['warn:passes', 'error:also passes']);
    });

    test('maxLevel debug forwards everything', () {
      final List<LogLevel> levels = <LogLevel>[];
      final ComponentLogConfig config = ComponentLogConfig(
        maxLevel: LogLevel.debug,
        onLog: (LogLevel level, String message) => levels.add(level),
      );

      final LogFn? resolved = config.resolve();
      resolved!(LogLevel.debug, '');
      resolved(LogLevel.info, '');
      resolved(LogLevel.warn, '');
      resolved(LogLevel.error, '');

      expect(levels, <LogLevel>[LogLevel.debug, LogLevel.info, LogLevel.warn, LogLevel.error]);
    });

    test('maxLevel error only forwards error', () {
      final List<LogLevel> levels = <LogLevel>[];
      final ComponentLogConfig config = ComponentLogConfig(
        maxLevel: LogLevel.error,
        onLog: (LogLevel level, String message) => levels.add(level),
      );

      final LogFn? resolved = config.resolve();
      resolved!(LogLevel.debug, '');
      resolved(LogLevel.info, '');
      resolved(LogLevel.warn, '');
      resolved(LogLevel.error, '');

      expect(levels, <LogLevel>[LogLevel.error]);
    });
  });
}
