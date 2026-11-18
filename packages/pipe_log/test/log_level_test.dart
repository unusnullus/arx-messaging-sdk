import 'package:pipe_log/pipe_log.dart';
import 'package:test/test.dart';

void main() {
  group('LogLevel.satisfies', () {
    test('debug satisfies only debug threshold', () {
      expect(LogLevel.debug.satisfies(LogLevel.debug), isTrue);
      expect(LogLevel.debug.satisfies(LogLevel.info), isFalse);
      expect(LogLevel.debug.satisfies(LogLevel.warn), isFalse);
      expect(LogLevel.debug.satisfies(LogLevel.error), isFalse);
      expect(LogLevel.debug.satisfies(LogLevel.fault), isFalse);
    });

    test('info satisfies debug and info thresholds', () {
      expect(LogLevel.info.satisfies(LogLevel.debug), isTrue);
      expect(LogLevel.info.satisfies(LogLevel.info), isTrue);
      expect(LogLevel.info.satisfies(LogLevel.warn), isFalse);
      expect(LogLevel.info.satisfies(LogLevel.error), isFalse);
      expect(LogLevel.info.satisfies(LogLevel.fault), isFalse);
    });

    test('warn satisfies debug, info, and warn thresholds', () {
      expect(LogLevel.warn.satisfies(LogLevel.debug), isTrue);
      expect(LogLevel.warn.satisfies(LogLevel.info), isTrue);
      expect(LogLevel.warn.satisfies(LogLevel.warn), isTrue);
      expect(LogLevel.warn.satisfies(LogLevel.error), isFalse);
      expect(LogLevel.warn.satisfies(LogLevel.fault), isFalse);
    });

    test('error satisfies debug, info, warn, and error thresholds', () {
      expect(LogLevel.error.satisfies(LogLevel.debug), isTrue);
      expect(LogLevel.error.satisfies(LogLevel.info), isTrue);
      expect(LogLevel.error.satisfies(LogLevel.warn), isTrue);
      expect(LogLevel.error.satisfies(LogLevel.error), isTrue);
      expect(LogLevel.error.satisfies(LogLevel.fault), isFalse);
    });

    test('fault satisfies all thresholds', () {
      expect(LogLevel.fault.satisfies(LogLevel.debug), isTrue);
      expect(LogLevel.fault.satisfies(LogLevel.info), isTrue);
      expect(LogLevel.fault.satisfies(LogLevel.warn), isTrue);
      expect(LogLevel.fault.satisfies(LogLevel.error), isTrue);
      expect(LogLevel.fault.satisfies(LogLevel.fault), isTrue);
    });
  });

  group('LogLevel ordering', () {
    test('debug < info < warn < error < fault', () {
      expect(LogLevel.debug.index, lessThan(LogLevel.info.index));
      expect(LogLevel.info.index, lessThan(LogLevel.warn.index));
      expect(LogLevel.warn.index, lessThan(LogLevel.error.index));
      expect(LogLevel.error.index, lessThan(LogLevel.fault.index));
    });
  });
}
