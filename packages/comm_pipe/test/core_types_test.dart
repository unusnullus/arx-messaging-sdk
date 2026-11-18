import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

void main() {
  group('EventType', () {
    test('fromWireValue resolves built-in types', () {
      expect(TestEventTypes.fromWireValue('direct_message'), TestEventTypes.directMessage);
      expect(TestEventTypes.fromWireValue('incoming_call'), TestEventTypes.incomingCall);
      expect(TestEventTypes.fromWireValue('user_online'), TestEventTypes.userOnline);
      expect(TestEventTypes.fromWireValue('message_ack'), EventType.commPipeAck);
    });

    test('fromWireValue returns null for unknown types', () {
      expect(TestEventTypes.fromWireValue('unknown_thing'), isNull);
    });

    test('channel assignment is correct', () {
      expect(TestEventTypes.directMessage.channel, EventChannel.message);
      expect(TestEventTypes.incomingCall.channel, EventChannel.call);
      expect(TestEventTypes.chatTyping.channel, EventChannel.presence);
      expect(EventType.commPipeAck.channel, EventChannel.system);
    });

    test('equality by wireValue', () {
      const a = EventType('direct_message', EventChannel.message);
      expect(a, equals(TestEventTypes.directMessage));
    });
  });

  group('EventStatus', () {
    test('index ordering matches lifecycle', () {
      expect(EventStatus.queued.index, lessThan(EventStatus.sending.index));
      expect(EventStatus.sending.index, lessThan(EventStatus.sent.index));
      expect(EventStatus.sent.index, lessThan(EventStatus.delivered.index));
      expect(EventStatus.delivered.index, lessThan(EventStatus.failed.index));
    });
  });

  group('SendTicket', () {
    test('tracks status transitions', () async {
      final ticket = SendTicket(eventId: 'e1');
      final statuses = <EventStatus>[];
      ticket.status.listen(statuses.add);

      ticket.advance(EventStatus.sending);
      ticket.advance(EventStatus.sent);
      ticket.advance(EventStatus.delivered);

      await Future<void>.delayed(Duration.zero);

      expect(statuses, [EventStatus.sending, EventStatus.sent, EventStatus.delivered]);
    });

    test('cancel succeeds only when queued', () {
      final ticket = SendTicket(eventId: 'e2');
      expect(ticket.cancel(), isTrue);
      expect(ticket.currentStatus, EventStatus.cancelled);

      final ticket2 = SendTicket(eventId: 'e3');
      ticket2.advance(EventStatus.sending);
      expect(ticket2.cancel(), isFalse);
    });

    test('waitFor completes when target reached', () async {
      final ticket = SendTicket(eventId: 'e4');

      final future = ticket.waitFor(EventStatus.sent);
      ticket.advance(EventStatus.sending);
      ticket.advance(EventStatus.sent);

      await expectLater(future, completes);
    });
  });

  group('Envelope', () {
    test('envelope data is readable', () {
      final envelope = Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {'text': 'hi'}, sender: 'sender1', timestamp: 1000);
      expect(envelope.id, 'e1');
      expect(envelope.sender, 'sender1');
      expect(envelope.payload['text'], 'hi');
    });
  });
}
