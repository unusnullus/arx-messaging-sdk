import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

void main() {
  group('StatusTracker (extended)', () {
    late StatusTracker tracker;

    setUp(() => tracker = StatusTracker());
    tearDown(() => tracker.dispose());

    test('advance on untracked ID does not throw', () {
      expect(() => tracker.advance('nonexistent', EventStatus.sent), returnsNormally);
    });

    test('advance on untracked ID is no-op and emits nothing', () async {
      final events = <StatusChangeEvent>[];
      tracker.changes.listen(events.add);

      tracker.advance('orphan', EventStatus.failed);
      await Future<void>.delayed(Duration.zero);

      expect(events, isEmpty);
    });

    test('ticket is removed on failed', () {
      tracker.track('e1');
      tracker.advance('e1', EventStatus.failed);
      expect(tracker.getTicket('e1'), isNull);
    });

    test('ticket is removed on cancelled', () {
      tracker.track('e1');
      tracker.advance('e1', EventStatus.cancelled);
      expect(tracker.getTicket('e1'), isNull);
    });

    test('ticket is removed on deliveredNoAck', () {
      tracker.track('e1');
      tracker.advance('e1', EventStatus.deliveredNoAck);
      expect(tracker.getTicket('e1'), isNull);
    });

    test('ticket persists through non-terminal statuses only', () {
      tracker.track('e1');
      tracker.advance('e1', EventStatus.sending);
      expect(tracker.getTicket('e1'), isNotNull);
      tracker.advance('e1', EventStatus.sent);
      expect(tracker.getTicket('e1'), isNotNull);
      tracker.advance('e1', EventStatus.delivered);
      expect(tracker.getTicket('e1'), isNull);
    });

    test('advance after failed is no-op and emits nothing', () async {
      final events = <StatusChangeEvent>[];
      tracker.changes.listen(events.add);

      tracker.track('e1');
      tracker.advance('e1', EventStatus.failed);
      tracker.advance('e1', EventStatus.sending);

      await Future<void>.delayed(Duration.zero);

      expect(events.length, 1);
      expect(events.first.eventId, 'e1');
      expect(events.first.status, EventStatus.failed);
    });

    test('advance after cancelled is no-op and emits nothing', () async {
      final events = <StatusChangeEvent>[];
      tracker.changes.listen(events.add);

      tracker.track('e1');
      tracker.advance('e1', EventStatus.cancelled);
      tracker.advance('e1', EventStatus.sent);

      await Future<void>.delayed(Duration.zero);

      expect(events.length, 1);
      expect(events.first.eventId, 'e1');
      expect(events.first.status, EventStatus.cancelled);
    });

    test('multiple tickets are tracked independently', () {
      final t1 = tracker.track('e1');
      final t2 = tracker.track('e2');

      tracker.advance('e1', EventStatus.sent);
      expect(t1.currentStatus, EventStatus.sent);
      expect(t2.currentStatus, EventStatus.queued);
    });

    test('changes stream aggregates all events', () async {
      final events = <StatusChangeEvent>[];
      tracker.changes.listen(events.add);

      tracker.trackRecipient(groupId: 'g1', eventId: 'e1', recipientAddr: 'r1');
      tracker.trackRecipient(groupId: 'g1', eventId: 'e2', recipientAddr: 'r2');
      tracker.advance('e1', EventStatus.sending);
      tracker.advance('e2', EventStatus.sending);
      tracker.advance('e1', EventStatus.sent);

      await Future<void>.delayed(Duration.zero);

      expect(events.length, 3);
      expect(events[0].eventId, 'e1');
      expect(events[0].groupId, 'g1');
      expect(events[0].recipientAddr, 'r1');
      expect(events[1].eventId, 'e2');
      expect(events[1].groupId, 'g1');
      expect(events[1].recipientAddr, 'r2');
      expect(events[2].eventId, 'e1');
    });

    test('dispose clears all tickets', () {
      tracker.track('e1');
      tracker.track('e2');
      tracker.dispose();
      expect(tracker.getTicket('e1'), isNull);
      expect(tracker.getTicket('e2'), isNull);
    });

    test('StatusChangeEvent toString is readable', () {
      const event = StatusChangeEvent(groupId: 'g1', eventId: 'e1', recipientAddr: 'r1', status: EventStatus.delivered);
      expect(event.toString(), contains('e1'));
      expect(event.toString(), contains('delivered'));
    });

    // ── PRD-CP-41 §B12 — cancel on advanced ticket ────────────────────

    test('PRD-CP-41 B12: cancel on a ticket past queued returns false and emits nothing', () async {
      final List<StatusChangeEvent> events = <StatusChangeEvent>[];
      tracker.changes.listen(events.add);

      tracker.track('e1');
      tracker.advance('e1', EventStatus.sending);
      // Drain the sending event from the buffer first.
      await Future<void>.delayed(Duration.zero);
      events.clear();

      final bool cancelled = tracker.cancel('e1');

      await Future<void>.delayed(Duration.zero);
      expect(cancelled, isFalse);
      expect(events, isEmpty, reason: 'no transition emitted when cancel is rejected');
    });

    test('PRD-CP-41 B12: cancel on an unknown eventId returns false', () async {
      final List<StatusChangeEvent> events = <StatusChangeEvent>[];
      tracker.changes.listen(events.add);

      expect(tracker.cancel('does-not-exist'), isFalse);
      await Future<void>.delayed(Duration.zero);
      expect(events, isEmpty);
    });
  });
}
