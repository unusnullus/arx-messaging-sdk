import 'dart:async';

import 'event_status.dart';

/// Handle returned by [CommPipe.send] that lets callers track the delivery
/// lifecycle of a single outbound event.
class SendTicket {
  /// Unique event ID matching the [Envelope.id].
  final String eventId;
  final bool Function()? _onCancel;

  final StreamController<EventStatus> _controller = StreamController<EventStatus>.broadcast();

  EventStatus _current = EventStatus.queued;

  SendTicket({required this.eventId, bool Function()? onCancel}) : _onCancel = onCancel;

  /// Broadcast stream of status transitions.
  Stream<EventStatus> get status => _controller.stream;

  /// The most recent status snapshot.
  EventStatus get currentStatus => _current;

  /// Convenience: returns a future that completes when the event reaches
  /// [target] status or fails with [StateError] if the stream closes
  /// before the target is reached, or [TimeoutException] on timeout.
  Future<void> waitFor(EventStatus target, {Duration? timeout}) {
    if (_current.index >= target.index) return Future<void>.value();

    if (_controller.isClosed) {
      return Future<void>.error(StateError('SendTicket already closed at $_current, cannot reach $target'));
    }

    final Completer<void> completer = Completer<void>();
    late StreamSubscription<EventStatus> sub;

    sub = _controller.stream.listen(
      (EventStatus status) {
        if (status.index >= target.index && !completer.isCompleted) {
          completer.complete();
          sub.cancel();
        }
      },
      onError: (Object error) {
        if (!completer.isCompleted) {
          completer.completeError(error);
          sub.cancel();
        }
      },
      onDone: () {
        if (!completer.isCompleted) {
          completer.completeError(
            StateError(
              'SendTicket stream closed before reaching $target '
              '(current: $_current)',
            ),
          );
        }
      },
    );

    if (timeout != null) {
      return completer.future.timeout(
        timeout,
        onTimeout: () {
          sub.cancel();
          throw TimeoutException('SendTicket did not reach $target within $timeout');
        },
      );
    }
    return completer.future;
  }

  /// Request cancellation. Only effective while status is [EventStatus.queued].
  /// Returns `true` if the event was successfully cancelled.
  bool cancel() {
    if (_current != EventStatus.queued) return false;
    if (_onCancel != null) return _onCancel();
    advance(EventStatus.cancelled);
    return true;
  }

  /// Push the ticket to the next status. Used internally by the pipe.
  void advance(EventStatus next) {
    _current = next;
    _controller.add(next);
    if (next.isTerminal) {
      _controller.close();
    }
  }

  /// Release resources. Idempotent.
  void dispose() {
    if (!_controller.isClosed) _controller.close();
  }
}
