import 'package:comm_pipe/src/outbound/outbound_stall.dart';
import 'package:test/test.dart';

/// AM-2071 — the stall warning used to report raw wall-clock time and assert a
/// stalled POST. Every "stall" in the report that prompted the ticket matched a
/// log silence of the same length: the Mac was asleep, not the socket.
void main() {
  const Duration tick = Duration(milliseconds: 500);
  const int threshold = 15000;

  group('OutboundStallClock', () {
    test('checks one tick apart accumulate no suspension', () {
      final OutboundStallClock clock = OutboundStallClock(tick: tick);
      for (int ms = 500; ms <= 20000; ms += 500) {
        clock.check(ms);
      }
      expect(clock.suspendedMs, 0);
    });

    test('a long gap between checks counts as suspension, minus the tick it replaced', () {
      final OutboundStallClock clock = OutboundStallClock(tick: tick)
        ..check(500)
        ..check(1000)
        // The machine slept for ~15 minutes; the next tick is the first after wake.
        ..check(1000 + 903266);
      expect(clock.suspendedMs, 903266 - 500);
    });

    test('a slow but live loop (a few seconds between ticks) is not suspension', () {
      final OutboundStallClock clock = OutboundStallClock(tick: tick)
        ..check(500)
        ..check(3500);
      expect(clock.suspendedMs, 0);
    });

    test('suspension right after the send starts is counted too', () {
      final OutboundStallClock clock = OutboundStallClock(tick: tick)..check(941079);
      expect(clock.suspendedMs, 941079 - 500);
    });
  });

  group('outboundStallReport', () {
    test('nothing below the threshold', () {
      expect(outboundStallReport(elapsedMs: 14999, suspendedMs: 0, thresholdMs: threshold), isNull);
    });

    test('a genuinely long send while awake is a stall, at warn', () {
      final ({bool stalled, String message})? report = outboundStallReport(elapsedMs: 20000, suspendedMs: 0, thresholdMs: threshold);
      expect(report!.stalled, isTrue);
      expect(report.message, contains('likely a stalled POST'));
    });

    test('a threshold crossed only by sleep is not reported as a stall, and makes no causal claim', () {
      final ({bool stalled, String message})? report = outboundStallReport(elapsedMs: 904266, suspendedMs: 902766, thresholdMs: threshold);
      expect(report!.stalled, isFalse);
      expect(report.message, isNot(contains('stalled POST')));
      expect(report.message, isNot(contains('half-open')));
      expect(report.message, contains('suspended'));
    });

    test('a send that stays stuck after waking becomes a stall once its running time passes the threshold', () {
      final ({bool stalled, String message})? report = outboundStallReport(
        elapsedMs: 902766 + 16000,
        suspendedMs: 902766,
        thresholdMs: threshold,
      );
      expect(report!.stalled, isTrue);
    });
  });
}
