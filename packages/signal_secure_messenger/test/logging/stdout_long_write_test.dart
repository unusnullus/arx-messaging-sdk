import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

void main() {
  group('stdoutWritelnLong', () {
    // Pin: both branches must complete without throwing — the function
    // is the entire I/O sink for `defaultConsoleLogConfig`, so a runtime
    // failure here would silently break logging across the whole
    // package.

    test('short input (≤ 12000 chars) returns without throwing', () {
      expect(() => stdoutWritelnLong('short line'), returnsNormally);
    });

    test('exact 12000-char input returns without throwing (boundary case)', () {
      final String boundary = 'x' * 12000;
      expect(() => stdoutWritelnLong(boundary), returnsNormally);
    });

    test('12001-char input takes the chunk-split branch without throwing', () {
      final String overshoot = 'x' * 12001;
      expect(() => stdoutWritelnLong(overshoot), returnsNormally);
    });

    test('very long input (5 chunks worth) takes the chunk-split branch without throwing', () {
      final String huge = 'y' * (12000 * 5 + 7);
      expect(() => stdoutWritelnLong(huge), returnsNormally);
    });

    test('empty input returns without throwing', () {
      expect(() => stdoutWritelnLong(''), returnsNormally);
    });

    test(
      'split branch emits exactly N+1 stdout lines (header + N parts)',
      () {
        // Cannot intercept `stdout.writeln` from in-process tests. See
        // PRD-SSM-01 Risk 3 — the split arithmetic is owned by a
        // pure expression (`(line.length / chunkSize).ceil()`) which
        // would benefit from a sink-injection refactor (out of scope
        // for SSM-01).
      },
      skip: 'tracked in PRD-SSM-01: needs test seam (cannot intercept dart:io stdout in-process)',
    );
  });
}
