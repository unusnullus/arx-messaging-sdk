/// AM-2071 — suspension-aware accounting for the outbound stall warning.
///
/// The pipe times an in-flight batch send with a [Stopwatch], and a stopwatch
/// counts wall-clock time, including every stretch where the whole isolate is
/// suspended. On a desktop that sleeps routinely, a send that started before
/// the lid closed reads as "in flight for 900 s" the moment the machine wakes,
/// although nothing was stalled. The old warning then asserted a cause — "likely
/// a stalled POST (half-open socket after sleep)" — and it was convincing enough
/// to produce a false ticket.
///
/// The stall check runs on every batch tick while a send is in flight, so while
/// the event loop is alive consecutive checks are about one tick apart. A gap
/// far longer than that means the loop did not run: the process (or machine)
/// was suspended. [OutboundStallClock] accumulates those gaps, so only the time
/// the loop was actually running counts toward a stall.
class OutboundStallClock {
  OutboundStallClock({required Duration tick}) : _suspendGapMs = _suspendGapFor(tick), _tickMs = tick.inMilliseconds;

  final int _tickMs;
  final int _suspendGapMs;
  int _lastCheckMs = 0;
  int _suspendedMs = 0;

  /// A check this long after the previous one is treated as suspension: ten
  /// ticks, and never under five seconds, so a busy but live loop (a slow
  /// frame, GC) is not mistaken for sleep.
  static int _suspendGapFor(Duration tick) {
    final int tenTicks = tick.inMilliseconds * 10;
    return tenTicks > 5000 ? tenTicks : 5000;
  }

  /// Records a check at [elapsedMs] since the send started.
  void check(int elapsedMs) {
    final int gap = elapsedMs - _lastCheckMs;
    if (gap > _suspendGapMs) _suspendedMs += gap - _tickMs;
    _lastCheckMs = elapsedMs;
  }

  /// Time the loop is estimated to have been suspended during this send.
  int get suspendedMs => _suspendedMs;
}

/// The stall report for an in-flight send, or `null` when none is due.
///
/// Only time the event loop was running ([elapsedMs] minus [suspendedMs]) can
/// support the "stalled POST" diagnosis, so `stalled` is true only then. When
/// the threshold is crossed only because the process was suspended, the
/// message says so and makes no causal claim.
({bool stalled, String message})? outboundStallReport({required int elapsedMs, required int suspendedMs, required int thresholdMs}) {
  if (elapsedMs < thresholdMs) return null;
  final int activeMs = elapsedMs - suspendedMs;
  if (activeMs >= thresholdMs) {
    return (
      stalled: true,
      message:
          'outbound flush skipped: batch send in flight for ${activeMs}ms of running time '
          '(${elapsedMs}ms wall-clock, ~${suspendedMs}ms suspended; threshold ${thresholdMs}ms) — '
          'likely a stalled POST; the queue will not drain until it resolves or times out',
    );
  }
  return (
    stalled: false,
    message:
        'outbound flush skipped: batch send started ${elapsedMs}ms ago wall-clock, but ~${suspendedMs}ms '
        'of that the process was suspended (only ${activeMs}ms running) — not a stall; waiting for it to resolve',
  );
}
