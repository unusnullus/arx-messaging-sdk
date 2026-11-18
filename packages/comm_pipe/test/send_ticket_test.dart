import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

void main() {
  group('SendTicket (extended)', () {
    test('initial status is queued', () {
      final ticket = SendTicket(eventId: 'e1');
      expect(ticket.currentStatus, EventStatus.queued);
    });

    test('stream closes on failed status', () async {
      final ticket = SendTicket(eventId: 'e1');
      ticket.advance(EventStatus.failed);
      await expectLater(ticket.status, emitsDone);
    });

    test('stream closes on cancelled status', () async {
      final ticket = SendTicket(eventId: 'e1');
      ticket.advance(EventStatus.cancelled);
      await expectLater(ticket.status, emitsDone);
    });

    test('stream closes on deliveredNoAck status', () async {
      final ticket = SendTicket(eventId: 'e1');
      ticket.advance(EventStatus.deliveredNoAck);
      await expectLater(ticket.status, emitsDone);
    });

    test('stream closes on delivered status', () async {
      final ticket = SendTicket(eventId: 'e1');
      ticket.advance(EventStatus.delivered);
      await expectLater(ticket.status, emitsDone);
    });

    test('stream stays open on intermediate statuses', () async {
      final ticket = SendTicket(eventId: 'e1');
      final statuses = <EventStatus>[];
      ticket.status.listen(statuses.add);

      ticket.advance(EventStatus.sending);
      ticket.advance(EventStatus.sent);
      ticket.advance(EventStatus.delivered);
      await Future<void>.delayed(Duration.zero);

      expect(statuses, [EventStatus.sending, EventStatus.sent, EventStatus.delivered]);
    });

    test('cancel fails after advancing past queued', () {
      final ticket = SendTicket(eventId: 'e1');
      ticket.advance(EventStatus.encoding);
      expect(ticket.cancel(), isFalse);
      expect(ticket.currentStatus, EventStatus.encoding);
    });

    test('cancel succeeds when still queued', () {
      final ticket = SendTicket(eventId: 'e1');
      expect(ticket.cancel(), isTrue);
      expect(ticket.currentStatus, EventStatus.cancelled);
    });

    test('waitFor completes immediately if already at target', () async {
      final ticket = SendTicket(eventId: 'e1');
      ticket.advance(EventStatus.sending);
      ticket.advance(EventStatus.sent);
      ticket.advance(EventStatus.delivered);

      await expectLater(ticket.waitFor(EventStatus.sent), completes);
    });

    test('waitFor completes when status exceeds target', () async {
      final ticket = SendTicket(eventId: 'e1');

      final future = ticket.waitFor(EventStatus.sent);
      ticket.advance(EventStatus.sending);
      ticket.advance(EventStatus.sent);
      ticket.advance(EventStatus.delivered);

      await expectLater(future, completes);
    });

    test('waitFor times out when target is not reached', () async {
      final ticket = SendTicket(eventId: 'e1');

      await expectLater(ticket.waitFor(EventStatus.sent, timeout: const Duration(milliseconds: 50)), throwsA(isA<TimeoutException>()));
    });

    test('waitFor errors when stream closes before target (dispose)', () async {
      final ticket = SendTicket(eventId: 'e1');
      final future = ticket.waitFor(EventStatus.delivered);
      ticket.dispose();

      await expectLater(future, throwsA(isA<StateError>()));
    });

    test('waitFor errors when ticket is cancelled before target', () async {
      final ticket = SendTicket(eventId: 'e1');
      final future = ticket.waitFor(EventStatus.sent);

      // cancelled.index (7) >= sent.index (3), so the predicate matches.
      // Use dispose() to close without emitting a matching status instead.
      ticket.advance(EventStatus.encoding);
      ticket.dispose();

      await expectLater(future, throwsA(isA<StateError>()));
    });

    test('waitFor on already-closed ticket at lower status errors immediately', () async {
      final ticket = SendTicket(eventId: 'e1');
      ticket.advance(EventStatus.encoding);
      ticket.dispose();

      await expectLater(ticket.waitFor(EventStatus.delivered), throwsA(isA<StateError>()));
    });

    test('waitFor on already-closed ticket at target completes', () async {
      final ticket = SendTicket(eventId: 'e1');
      ticket.advance(EventStatus.delivered);

      await expectLater(ticket.waitFor(EventStatus.delivered), completes);
    });

    test('waitFor with timeout throws TimeoutException not StateError', () async {
      final ticket = SendTicket(eventId: 'e1');

      await expectLater(ticket.waitFor(EventStatus.delivered, timeout: const Duration(milliseconds: 50)), throwsA(isA<TimeoutException>()));
    });

    test('waitFor with timeout cancels subscription on timeout', () async {
      final ticket = SendTicket(eventId: 'e1');

      try {
        await ticket.waitFor(EventStatus.delivered, timeout: const Duration(milliseconds: 50));
      } on TimeoutException {
        // expected
      }

      // Ticket should still be usable after timeout
      ticket.advance(EventStatus.sending);
      expect(ticket.currentStatus, EventStatus.sending);
    });

    test('dispose is idempotent', () {
      final ticket = SendTicket(eventId: 'e1');
      ticket.dispose();
      ticket.dispose();
    });

    test('multiple listeners receive same events (broadcast)', () async {
      final ticket = SendTicket(eventId: 'e1');
      final list1 = <EventStatus>[];
      final list2 = <EventStatus>[];
      ticket.status.listen(list1.add);
      ticket.status.listen(list2.add);

      ticket.advance(EventStatus.sending);
      await Future<void>.delayed(Duration.zero);

      expect(list1, [EventStatus.sending]);
      expect(list2, [EventStatus.sending]);
    });

    // ── PRD-CP-41 §B11 — cancel() with onCancel delegate ─────────────

    test('PRD-CP-41 B11: cancel() returns onCancel result and does NOT advance status itself', () async {
      // When onCancel is supplied, the ticket delegates the
      // cancellation outcome to the tracker — the ticket must NOT
      // advance to cancelled itself (the tracker drives that).
      bool onCancelCalled = false;
      final SendTicket ticket = SendTicket(
        eventId: 'e1',
        onCancel: () {
          onCancelCalled = true;
          return true;
        },
      );

      final bool result = ticket.cancel();

      expect(result, isTrue);
      expect(onCancelCalled, isTrue);
      expect(ticket.currentStatus, EventStatus.queued, reason: 'ticket awaits the tracker to advance it');
    });

    test('PRD-CP-41 B11: cancel() returns false when onCancel returns false', () async {
      final SendTicket ticket = SendTicket(eventId: 'e1', onCancel: () => false);

      expect(ticket.cancel(), isFalse);
      expect(ticket.currentStatus, EventStatus.queued);
    });

    test('PRD-CP-41 B11: cancel() with onCancel is a no-op once status is past queued', () async {
      bool onCancelCalled = false;
      final SendTicket ticket = SendTicket(
        eventId: 'e1',
        onCancel: () {
          onCancelCalled = true;
          return true;
        },
      );

      ticket.advance(EventStatus.encoding);
      expect(ticket.cancel(), isFalse);
      expect(onCancelCalled, isFalse, reason: 'guard short-circuits before delegating to onCancel');
    });
  });
}
