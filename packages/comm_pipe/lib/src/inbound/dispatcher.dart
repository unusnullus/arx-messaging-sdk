import 'dart:async';

import '../types/envelope.dart';
import '../types/event_channel.dart';
import '../types/event_type.dart';

/// Subscription filter used by [Dispatcher.subscribe].
class SubscriptionFilter {
  final EventChannel channel;
  final Set<EventType>? types;

  const SubscriptionFilter({required this.channel, this.types});

  bool matches(Envelope envelope) {
    if (envelope.type.channel != channel) return false;
    if (types != null && !types!.contains(envelope.type)) return false;
    return true;
  }
}

/// Routes decoded [Envelope]s to matching subscriber streams.
class Dispatcher {
  final List<_Subscription> _subscriptions = [];

  /// Create a broadcast subscription for [channel], optionally limited
  /// to specific [types].
  Stream<Envelope> subscribe(EventChannel channel, {Set<EventType>? types}) {
    final filter = SubscriptionFilter(channel: channel, types: types);
    final controller = StreamController<Envelope>.broadcast(onCancel: () => _subscriptions.removeWhere((s) => s.filter == filter));
    _subscriptions.add(_Subscription(filter: filter, controller: controller));
    return controller.stream;
  }

  /// Dispatch [envelope] to all matching subscribers.
  ///
  /// Returns how many subscribers it was handed to. AM-2066 — this used to be
  /// `void`, which made a dropped frame indistinguishable from a delivered one:
  /// the controllers are BROADCAST, so an `add` with no matching subscription
  /// goes nowhere and reports nothing. A handler that failed to (re)subscribe —
  /// e.g. a pipe rebuild that threw between `_teardownCommPipe()` and
  /// `MessageChannelHandler(...)..start()` — then swallows every inbound event
  /// on that channel in complete silence. Callers log a zero as a WARN, which
  /// turns "the envelope never reached the handler" into a positive assertion
  /// instead of an inference from a missing downstream line.
  int dispatch(Envelope envelope) {
    int delivered = 0;
    for (final sub in _subscriptions) {
      // A stream that nobody has begun to listen to drops what is added.
      if (sub.filter.matches(envelope) && sub.controller.hasListener) {
        sub.controller.add(envelope);
        delivered++;
      }
    }
    return delivered;
  }

  void dispose() {
    for (final sub in _subscriptions) {
      sub.controller.close();
    }
    _subscriptions.clear();
  }
}

class _Subscription {
  final SubscriptionFilter filter;
  final StreamController<Envelope> controller;

  _Subscription({required this.filter, required this.controller});
}
