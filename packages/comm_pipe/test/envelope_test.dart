import 'package:comm_pipe/comm_pipe.dart';
import 'fixtures/test_event_types.dart';
import 'package:test/test.dart';

void main() {
  group('Envelope', () {
    test('constructor initializes fields', () {
      final envelope = Envelope(
        id: 'e1',
        type: TestEventTypes.directMessage,
        payload: {'k': 'v'},
        sender: 's1',
        recipients: ['r1'],
        timestamp: 1000,
        metadata: {'m': true},
      );
      expect(envelope.id, 'e1');
      expect(envelope.payload['k'], 'v');
      expect(envelope.sender, 's1');
      expect(envelope.recipients, ['r1']);
      expect(envelope.metadata['m'], true);
    });

    test('toString contains meaningful fields', () {
      final envelope = Envelope(
        id: 'e1',
        type: TestEventTypes.incomingCall,
        payload: {},
        sender: 'sender1',
        recipients: ['r1', 'r2'],
        timestamp: 5000,
      );
      final str = envelope.toString();
      expect(str, contains('e1'));
      expect(str, contains('incoming_call'));
      expect(str, contains('sender1'));
    });

    test('default recipients and metadata are empty', () {
      final envelope = Envelope(id: 'e1', type: TestEventTypes.directMessage, payload: {}, timestamp: 0);
      expect(envelope.recipients, isEmpty);
      expect(envelope.metadata, isEmpty);
      expect(envelope.sender, isNull);
    });

    test('payload is accessible', () {
      final envelope = Envelope(
        id: 'e1',
        type: TestEventTypes.directMessage,
        payload: {
          'key': 'value',
          'nested': {'a': 1},
        },
        timestamp: 1000,
      );
      expect(envelope.payload['key'], 'value');
      expect((envelope.payload['nested'] as Map)['a'], 1);
    });
  });
}
