import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

void main() {
  group('StatusTracker', () {
    late StatusTracker tracker;

    setUp(() => tracker = StatusTracker());
    tearDown(() => tracker.dispose());

    test('track creates a ticket', () {
      final ticket = tracker.track('e1');
      expect(ticket.eventId, 'e1');
      expect(ticket.currentStatus, EventStatus.queued);
    });

    test('advance updates ticket and emits on changes stream', () async {
      tracker.track('e1');
      final events = <StatusChangeEvent>[];
      tracker.changes.listen(events.add);

      tracker.advance('e1', EventStatus.sending);
      tracker.advance('e1', EventStatus.sent);

      await Future<void>.delayed(Duration.zero);

      expect(events.length, 2);
      expect(events[0].status, EventStatus.sending);
      expect(events[1].status, EventStatus.sent);
      expect(events[0].groupId, 'e1');
      expect(events[0].recipientAddr, '');
    });

    test('ticket is removed on terminal status', () {
      tracker.track('e1');
      tracker.advance('e1', EventStatus.failed);
      expect(tracker.getTicket('e1'), isNull);
    });

    test('cancel removes queued ticket and emits cancelled change', () async {
      final ticket = tracker.track('e1');
      final events = <StatusChangeEvent>[];
      tracker.changes.listen(events.add);

      expect(ticket.cancel(), isTrue);
      await Future<void>.delayed(Duration.zero);

      expect(tracker.getTicket('e1'), isNull);
      expect(events.any((e) => e.status == EventStatus.cancelled), isTrue);
    });

    test('getTicket returns null for untracked ids', () {
      expect(tracker.getTicket('nonexistent'), isNull);
    });

    test('trackRecipient emits recipient and group metadata', () async {
      tracker.trackRecipient(groupId: 'g1', eventId: 'e1', recipientAddr: 'r1');
      final events = <StatusChangeEvent>[];
      tracker.changes.listen(events.add);

      tracker.advance('e1', EventStatus.sent);
      await Future<void>.delayed(Duration.zero);

      expect(events, hasLength(1));
      expect(events.first.groupId, 'g1');
      expect(events.first.eventId, 'e1');
      expect(events.first.recipientAddr, 'r1');
      expect(events.first.status, EventStatus.sent);
    });
  });
}
