import 'dart:async';

import '../types/event_status.dart';
import '../types/send_ticket.dart';
import '../outbound/recipient_delivery.dart';

/// Notification emitted by [StatusTracker] when an outbound event's
/// delivery status changes.
class StatusChangeEvent {
  final String groupId;
  final String eventId;
  final String recipientAddr;
  final EventStatus status;

  const StatusChangeEvent({required this.groupId, required this.eventId, required this.recipientAddr, required this.status});

  @override
  String toString() => 'StatusChangeEvent(groupId: $groupId, eventId: $eventId, recipientAddr: $recipientAddr, status: $status)';
}

/// Tracks outbound event lifecycle and exposes per-event [SendTicket]s
/// plus a global [changes] stream.
class StatusTracker {
  final Map<String, SendTicket> _tickets = {};
  final Map<String, void Function(String eventId)> _onCancelled = {};
  final Map<String, _TrackedContext> _contexts = {};

  final StreamController<StatusChangeEvent> _changesController = StreamController<StatusChangeEvent>.broadcast();

  /// Global stream of all status transitions across all tracked events.
  Stream<StatusChangeEvent> get changes => _changesController.stream;

  /// Create and register a [SendTicket] for [eventId].
  ///
  /// Convenience API for single-recipient flows. For multi-recipient fanout,
  /// prefer [trackRecipient] to attach explicit tracking metadata.
  SendTicket track(
    String eventId, {
    String? groupId,
    String? recipientAddr,
    void Function(String eventId)? onCancelled,
    String? trackingId,
  }) {
    final String key = trackingId ?? eventId;
    if (onCancelled != null) _onCancelled[key] = onCancelled;
    _contexts[key] = _TrackedContext(groupId: groupId ?? eventId, eventId: eventId, recipientAddr: recipientAddr ?? '');
    final SendTicket ticket = SendTicket(eventId: eventId, onCancel: () => cancel(key));
    _tickets[key] = ticket;
    return ticket;
  }

  /// Create and register a recipient-scoped [SendTicket].
  SendTicket trackRecipient({
    required String groupId,
    required String eventId,
    required String recipientAddr,
    void Function(String eventId)? onCancelled,
    String? trackingId,
  }) {
    return track(eventId, groupId: groupId, recipientAddr: recipientAddr, onCancelled: onCancelled, trackingId: trackingId);
  }

  /// Attempt to cancel a tracked queued event.
  ///
  /// Returns `true` when cancellation succeeded.
  bool cancel(String eventId) {
    final ticket = _tickets[eventId];
    if (ticket == null || ticket.currentStatus != EventStatus.queued) {
      return false;
    }
    final context = _contexts[eventId];
    ticket.advance(EventStatus.cancelled);
    if (!_changesController.isClosed) {
      _changesController.add(
        StatusChangeEvent(
          groupId: context?.groupId ?? eventId,
          eventId: context?.eventId ?? eventId,
          recipientAddr: context?.recipientAddr ?? '',
          status: EventStatus.cancelled,
        ),
      );
    }
    _tickets.remove(eventId);
    final onCancelled = _onCancelled.remove(eventId);
    _contexts.remove(eventId);
    onCancelled?.call(eventId);
    return true;
  }

  /// Push [eventId] to [status].
  void advance(String eventId, EventStatus status) {
    final ticket = _tickets[eventId];
    if (ticket == null) {
      return;
    }
    final context = _contexts[eventId];
    ticket.advance(status);

    if (!_changesController.isClosed) {
      _changesController.add(
        StatusChangeEvent(
          groupId: context?.groupId ?? eventId,
          eventId: context?.eventId ?? eventId,
          recipientAddr: context?.recipientAddr ?? '',
          status: status,
        ),
      );
    }

    if (status.isTerminal) {
      _tickets.remove(eventId);
      _onCancelled.remove(eventId);
      _contexts.remove(eventId);
    }
  }

  /// Retrieve the ticket for [eventId], if still being tracked.
  SendTicket? getTicket(String eventId) => _tickets[eventId];

  SendTicket? getRecipientTicket(String eventId, String recipientAddr) =>
      _tickets[recipientDeliveryStorageId(eventId, recipientAddr)] ??
      (_contexts[eventId]?.recipientAddr == recipientAddr ? _tickets[eventId] : null);

  bool cancelRecipient(String eventId, String recipientAddr) {
    final String scoped = recipientDeliveryStorageId(eventId, recipientAddr);
    if (_tickets.containsKey(scoped)) return cancel(scoped);
    return _contexts[eventId]?.recipientAddr == recipientAddr && cancel(eventId);
  }

  void dispose() {
    for (final ticket in _tickets.values) {
      ticket.dispose();
    }
    _tickets.clear();
    _onCancelled.clear();
    _contexts.clear();
    _changesController.close();
  }
}

class _TrackedContext {
  final String groupId;
  final String eventId;
  final String recipientAddr;

  const _TrackedContext({required this.groupId, required this.eventId, required this.recipientAddr});
}
