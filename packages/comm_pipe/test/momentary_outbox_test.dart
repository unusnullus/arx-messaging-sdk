import 'package:comm_pipe/comm_pipe.dart';
import 'package:comm_pipe/src/outbound/momentary_outbox.dart';
import 'package:test/test.dart';

void main() {
  const EventType typing = EventType('typing', EventChannel.presence, encrypt: false, momentary: true);
  const EventType recording = EventType('recording', EventChannel.presence, encrypt: false, momentary: true);

  late Duration now;
  late MomentaryOutbox outbox;

  setUp(() {
    now = Duration.zero;
    outbox = MomentaryOutbox(life: const Duration(seconds: 10), most: 3, now: () => now);
  });

  OutboundEntry entry(String id, {String to = 'r1', EventType type = typing}) => OutboundEntry(
    eventId: id,
    type: type,
    recipientAddr: to,
    encodedPayload: '{}',
    createdAt: 1000,
    metadata: <String, dynamic>{'chatId': 'chat-of-$to'},
  );

  /// One that was begun just now.
  List<String> add(OutboundEntry entry) => outbox.add(entry, outbox.begin());

  List<String> idsOf(List<OutboundEntry> entries) => <String>[for (final OutboundEntry it in entries) it.eventId];

  test('the newest of a type takes the place of the one that waits for the same recipient', () {
    expect(add(entry('e1')), isEmpty);
    expect(add(entry('e2', to: 'r2')), isEmpty);
    expect(add(entry('e3')), <String>['e1']);
    expect(add(entry('e4', type: recording)), isEmpty);
    expect(idsOf(outbox.take(10).due), <String>['e2', 'e3', 'e4']);
    expect(outbox.isEmpty, isTrue);
  });

  test('acknowledgements never take the place of each other', () {
    expect(add(entry('a1', type: EventType.commPipeAck)), isEmpty);
    expect(add(entry('a2', type: EventType.commPipeAck)), isEmpty);
    expect(outbox.removeFor('r1'), isEmpty);
    expect(idsOf(outbox.take(10).due), <String>['a1', 'a2']);
  });

  test('when all is full, a new one takes the place of the first, and one that waits can still be replaced', () {
    for (int i = 0; i < 3; i++) {
      expect(add(entry('e$i', to: 'r$i')), isEmpty);
    }
    expect(add(entry('e3', to: 'r1')), <String>['e1']);
    expect(add(entry('e4', to: 'r3')), <String>['e0']);
    expect(idsOf(outbox.take(10).due), <String>['e2', 'e3', 'e4']);
  });

  test('when all is full, one that was renewed is not the first to go', () {
    for (int i = 0; i < 3; i++) {
      add(entry('e$i', to: 'r$i'));
    }
    add(entry('renewed', to: 'r0'));
    expect(add(entry('e3', to: 'r3')), <String>['e1']);
    expect(idsOf(outbox.take(10).due), <String>['e2', 'renewed', 'e3']);
  });

  test('what has waited too long does not go out', () {
    add(entry('old'));
    now = const Duration(seconds: 6);
    add(entry('young', to: 'r2'));
    now = const Duration(seconds: 10);
    final (:List<OutboundEntry> due, :List<String> over) = outbox.take(10);
    expect(idsOf(due), <String>['young']);
    expect(over, <String>['old']);
  });

  test('counts from when it was begun', () {
    final MomentaryStart start = outbox.begin();
    now = const Duration(seconds: 9);
    expect(outbox.since(start), const Duration(seconds: 9));
    expect(outbox.add(entry('slow'), start), isEmpty);
    now = const Duration(seconds: 10);
    expect(outbox.take(10).over, <String>['slow']);
  });

  test('what was begun before a clearing does not wait after it', () {
    final MomentaryStart start = outbox.begin();
    outbox.clear();
    expect(outbox.add(entry('e1'), start), <String>['e1']);
    expect(outbox.isEmpty, isTrue);
    expect(add(entry('e2')), isEmpty);
  });

  test('when all is full, those that have waited too long go before one that has not', () {
    add(entry('young', to: 'r0'));
    now = const Duration(seconds: 5);
    // It waits only from now on.
    add(entry('newer', to: 'r0'));
    add(entry('ack', type: EventType.commPipeAck));
    now = const Duration(seconds: 14);
    add(entry('last', to: 'r1'));
    now = const Duration(seconds: 15);
    expect(add(entry('fresh', to: 'r2')), <String>['newer', 'ack']);
    expect(idsOf(outbox.take(10).due), <String>['last', 'fresh']);
  });

  test('a message takes out every type for its recipient, and nothing else', () {
    outbox = MomentaryOutbox(most: 4, now: () => now);
    add(entry('t1'));
    add(entry('v1', type: recording));
    add(entry('t2', to: 'r2'));
    add(entry('a1', type: EventType.commPipeAck));
    expect(outbox.removeFor('r1'), <String>['t1', 'v1']);
    expect(outbox.removeFor('r1'), isEmpty);
    expect(idsOf(outbox.take(10).due), <String>['t2', 'a1']);
  });

  test('only as many as there is room for go out, the longest waiting first', () {
    for (int i = 0; i < 3; i++) {
      add(entry('e$i', to: 'r$i'));
    }
    expect(outbox.take(0).due, isEmpty);
    expect(idsOf(outbox.take(2).due), <String>['e0', 'e1']);
    expect(idsOf(outbox.take(2).due), <String>['e2']);
  });

  test('knows what went out not long ago, of what will be acknowledged', () {
    add(entry('a1', type: EventType.commPipeAck));
    outbox.take(1);
    expect(outbox.hasTaken('a1'), isFalse);
    for (int i = 0; i < 7; i++) {
      add(entry('e$i'));
      expect(outbox.hasTaken('e$i'), isFalse);
      outbox.take(1);
      expect(outbox.hasTaken('e$i'), isTrue);
    }
    expect(outbox.hasTaken('e0'), isFalse);
    expect(outbox.hasTaken('e1'), isTrue);
    outbox.forget('e1');
    expect(outbox.hasTaken('e1'), isFalse);
  });

  test('lets go by recipient, by metadata, by id and of everything', () {
    add(entry('e0', to: 'r0'));
    add(entry('e1'));
    add(entry('e2', to: 'r2'));
    expect(outbox.removeFor('r0'), <String>['e0']);
    expect(outbox.removeByMetadata('chatId', 'chat-of-r1'), <String>['e1']);
    outbox.remove('e2');
    expect(outbox.isEmpty, isTrue);
    add(entry('e3'));
    expect(outbox.clear(), <String>['e3']);
    expect(outbox.isEmpty, isTrue);
  });
}
