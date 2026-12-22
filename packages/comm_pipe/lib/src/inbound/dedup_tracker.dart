import 'dart:async';

import 'package:pipe_log/pipe_log.dart';

import '../store/event_store.dart';
import '../time/clock.dart';

/// Prevents reprocessing of duplicate inbound events by delegating
/// to the [EventStore]'s dedup interface.
class DedupTracker {
  final EventStore _store;
  final Clock _clock;
  final Duration _retentionPeriod;
  final Duration _evictionInterval;
  final LogFn? _onLog;
  Timer? _evictionTimer;

  DedupTracker({
    required EventStore store,
    required Clock clock,
    Duration retentionPeriod = const Duration(days: 7),
    Duration evictionInterval = const Duration(hours: 1),
    LogFn? onLog,
  }) : _store = store,
       _clock = clock,
       _retentionPeriod = retentionPeriod,
       _evictionInterval = evictionInterval,
       _onLog = onLog;

  /// Returns `true` if [eventId] has already been received.
  Future<bool> isDuplicate(String eventId) => _store.isDuplicate(eventId);

  /// Mark [eventId] as received so future checks return `true`.
  Future<void> record(String eventId) => _store.recordProcessed(eventId);

  /// Starts periodic eviction of old dedup records.
  void startEvictionTimer() {
    _evictionTimer?.cancel();
    unawaited(_evictOldProcessed());
    _evictionTimer = Timer.periodic(_evictionInterval, (_) => unawaited(_evictOldProcessed()));
  }

  /// Stops periodic eviction.
  void stopEvictionTimer() {
    _evictionTimer?.cancel();
    _evictionTimer = null;
  }

  Future<void> _evictOldProcessed() async {
    final int now = (await _clock.now()).millisecondsSinceEpoch;
    final int cutoff = now - _retentionPeriod.inMilliseconds;
    try {
      await _store.evictProcessedBefore(cutoff);
    } catch (error) {
      _onLog?.call(LogLevel.warn, 'failed to evict old dedup rows: cutoff=$cutoff error=${error.runtimeType}');
    }
  }
}
