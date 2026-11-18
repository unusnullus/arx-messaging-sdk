import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

void main() {
  group('AckMessage', () {
    test('encodes and decodes JSON', () {
      const ack = AckMessage(acknowledgedEventUuids: <String>['id-1', 'id-2']);

      final encoded = ack.toJson();
      final decoded = AckMessage.fromJson(encoded);

      expect(decoded.acknowledgedEventUuids, <String>['id-1', 'id-2']);
    });

    test('throws when acknowledgedEventUuids is missing', () {
      expect(() => AckMessage.fromMap(<String, dynamic>{}), throwsFormatException);
    });

    test('reads acknowledgedEventUuids from nested payload map', () {
      final decoded = AckMessage.fromMap(<String, dynamic>{
        'timestamp': 1,
        'payload': <String, dynamic>{
          'acknowledgedEventUuids': <String>['id-nested'],
        },
        'uuid': 'ack-id',
      });

      expect(decoded.acknowledgedEventUuids, <String>['id-nested']);
    });

    // ── PRD-CP-41 §B13 — _extractAcknowledgedEventUuids branches ─────

    test('PRD-CP-41 B13: parses nested payload as JSON-encoded string', () {
      final AckMessage ack = AckMessage.fromMap(<String, dynamic>{'payload': '{"acknowledgedEventUuids":["id-from-string"]}'});
      expect(ack.acknowledgedEventUuids, <String>['id-from-string']);
    });

    test('PRD-CP-41 B13: parses nested payload as untyped Map (cast branch)', () {
      // `Map<String, Object>` (not `Map<String, dynamic>`) hits the
      // `is Map` branch rather than `is Map<String, dynamic>`. Both
      // branches must extract the list.
      final Map<dynamic, dynamic> untypedPayload = <dynamic, dynamic>{
        'acknowledgedEventUuids': <String>['id-from-cast'],
      };
      final AckMessage ack = AckMessage.fromMap(<String, dynamic>{'payload': untypedPayload});
      expect(ack.acknowledgedEventUuids, <String>['id-from-cast']);
    });

    test('PRD-CP-41 B13: nested payload as malformed JSON string yields FormatException', () {
      // _extractAcknowledgedEventUuids returns null when the inner
      // jsonDecode throws → fromMap then sees `null` (not a List)
      // and throws FormatException.
      expect(() => AckMessage.fromMap(<String, dynamic>{'payload': '{not-json'}), throwsFormatException);
    });

    test('PRD-CP-41 B13: fromJson throws FormatException for non-object input', () {
      expect(() => AckMessage.fromJson('"a string"'), throwsFormatException);
      expect(() => AckMessage.fromJson('[1, 2, 3]'), throwsFormatException);
      expect(() => AckMessage.fromJson('42'), throwsFormatException);
    });

    test('PRD-CP-41 B13: list with non-string entries throws FormatException', () {
      expect(
        () => AckMessage.fromMap(<String, dynamic>{
          'acknowledgedEventUuids': <dynamic>['valid', 42, 'also-valid'],
        }),
        throwsFormatException,
      );
    });

    test('PRD-CP-41 B13: list with empty string entries throws FormatException', () {
      // The implementation rejects empty strings by filtering them
      // out and then comparing lengths — empty entries in the input
      // must be rejected, not silently dropped.
      expect(
        () => AckMessage.fromMap(<String, dynamic>{
          'acknowledgedEventUuids': <String>['', 'good'],
        }),
        throwsFormatException,
      );
    });

    test('PRD-CP-41 B13: empty list yields a valid (empty) AckMessage', () {
      final AckMessage ack = AckMessage.fromMap(<String, dynamic>{'acknowledgedEventUuids': <String>[]});
      expect(ack.acknowledgedEventUuids, isEmpty);
    });
  });
}
