import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

void main() {
  group('HeartbeatMessage (PRD-CP-43)', () {
    test('round-trips through the minimal {t,s} wire shape', () {
      const HeartbeatMessage message = HeartbeatMessage(sentAtMs: 1700000000123, seq: 42);
      expect(message.toMap(), <String, dynamic>{'t': 1700000000123, 's': 42});

      final HeartbeatMessage decoded = HeartbeatMessage.fromJson(message.toJson());
      expect(decoded.sentAtMs, 1700000000123);
      expect(decoded.seq, 42);
    });

    test('tolerates a missing seq (defaults to 0)', () {
      final HeartbeatMessage decoded = HeartbeatMessage.fromMap(<String, dynamic>{'t': 5});
      expect(decoded.sentAtMs, 5);
      expect(decoded.seq, 0);
    });

    test('rejects a payload without a numeric timestamp', () {
      expect(() => HeartbeatMessage.fromMap(<String, dynamic>{'s': 1}), throwsFormatException);
      expect(() => HeartbeatMessage.fromJson('[]'), throwsFormatException);
    });
  });
}
