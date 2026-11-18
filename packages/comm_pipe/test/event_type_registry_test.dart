import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

void main() {
  group('EventTypeRegistry', () {
    // The registry is purely a name → EventType resolver. It does not own
    // codec selection (that lives in CodecRegistry) or subscription
    // routing (that lives in Dispatcher). Locking these contracts down is
    // important because PRD-CP-37 made comm_pipe transport-agnostic by
    // moving every concrete EventType out of the package — only
    // EventType.commPipeAck remains intrinsic.

    test('commPipeAck is force-included when omitted from constructor', () {
      // PRD-CP-37 invariant: comm_pipe owns its ACK envelope and must be
      // able to round-trip it regardless of what the host app passes in.
      final EventTypeRegistry registry = EventTypeRegistry(const <EventType>[EventType('foo', EventChannel.message)]);

      expect(registry.fromWireValue(EventType.commPipeAck.wireValue), same(EventType.commPipeAck));
    });

    test('empty iterable still resolves the intrinsic message_ack and heartbeat', () {
      // PRD-CP-43 added commPipeHeartbeat as a second intrinsic type that
      // is force-included alongside commPipeAck.
      final EventTypeRegistry registry = EventTypeRegistry(const <EventType>[]);

      expect(registry.fromWireValue('message_ack'), same(EventType.commPipeAck));
      expect(registry.fromWireValue('heartbeat'), same(EventType.commPipeHeartbeat));
      expect(registry.values, hasLength(2));
    });

    test('caller-supplied commPipeAck is preserved (force-include is opportunistic)', () {
      // putIfAbsent — if the caller already declared the ACK, the
      // caller's instance wins. Asserts we don't accidentally clobber a
      // legitimate caller declaration.
      const EventType callerAck = EventType.commPipeAck;
      final EventTypeRegistry registry = EventTypeRegistry(const <EventType>[callerAck]);

      expect(registry.fromWireValue('message_ack'), same(callerAck));
      expect(registry.values.where((EventType t) => t.wireValue == 'message_ack'), hasLength(1));
    });

    test('duplicate wire values keep the last-declared entry', () {
      // Map literal builder semantics: later entries with the same key
      // overwrite earlier ones. PRD-CP-37 §"Risk 1" leans on this for
      // graceful handling of catalogue collisions across layers (the
      // reviewer is expected to spot the duplicate; we lock in the
      // overwrite behaviour so no entry is silently dropped).
      const EventType first = EventType('dup', EventChannel.message);
      const EventType second = EventType('dup', EventChannel.call);

      final EventTypeRegistry registry = EventTypeRegistry(const <EventType>[first, second]);

      expect(registry.fromWireValue('dup')!.channel, EventChannel.call);
    });

    test('values exposes the union of caller types and the intrinsic types', () {
      const EventType a = EventType('a', EventChannel.message);
      const EventType b = EventType('b', EventChannel.system);
      final EventTypeRegistry registry = EventTypeRegistry(const <EventType>[a, b]);

      final Set<String> wireValues = registry.values.map((EventType t) => t.wireValue).toSet();
      // PRD-CP-43 — heartbeat joins message_ack as a force-included type.
      expect(wireValues, <String>{'a', 'b', 'message_ack', 'heartbeat'});
    });

    test('fromWireValue returns null for unknown wire values', () {
      final EventTypeRegistry registry = EventTypeRegistry(const <EventType>[EventType('known', EventChannel.message)]);

      expect(registry.fromWireValue('unknown'), isNull);
      expect(registry.fromWireValue(''), isNull);
    });

    test('fromWireValue is case-sensitive', () {
      final EventTypeRegistry registry = EventTypeRegistry(const <EventType>[EventType('lowercase', EventChannel.message)]);

      expect(registry.fromWireValue('lowercase'), isNotNull);
      expect(registry.fromWireValue('LOWERCASE'), isNull);
      expect(registry.fromWireValue('Lowercase'), isNull);
    });
  });
}
