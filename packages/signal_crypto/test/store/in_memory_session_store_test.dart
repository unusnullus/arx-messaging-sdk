import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySessionStore, InMemorySignalProtocolStore;
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

void main() {
  late InMemorySessionStore store;

  setUp(() {
    store = InMemorySessionStore();
  });

  group('InMemorySessionStore', () {
    test('stores and loads session', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);
      final SessionRecord record = SessionRecord();

      await store.storeSession(address, record);
      final SessionRecord loaded = await store.loadSession(address);

      expect(loaded.serialize(), equals(record.serialize()));
    });

    test('loadSession returns fresh record for unknown address', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('unknown', 1);
      final SessionRecord loaded = await store.loadSession(address);

      expect(loaded, isNotNull);
    });

    test('containsSession returns true for stored session', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);
      await store.storeSession(address, SessionRecord());

      final bool result = await store.containsSession(address);
      expect(result, isTrue);
    });

    test('containsSession returns false for missing session', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('missing', 1);
      final bool result = await store.containsSession(address);
      expect(result, isFalse);
    });

    test('deleteSession removes the session', () async {
      const SignalProtocolAddress address = SignalProtocolAddress('alice', 1);
      await store.storeSession(address, SessionRecord());

      await store.deleteSession(address);
      final bool result = await store.containsSession(address);
      expect(result, isFalse);
    });

    test('deleteAllSessions removes all sessions for a name', () async {
      const SignalProtocolAddress addr1 = SignalProtocolAddress('alice', 1);
      const SignalProtocolAddress addr2 = SignalProtocolAddress('alice', 2);
      const SignalProtocolAddress addrBob = SignalProtocolAddress('bob', 1);

      await store.storeSession(addr1, SessionRecord());
      await store.storeSession(addr2, SessionRecord());
      await store.storeSession(addrBob, SessionRecord());

      await store.deleteAllSessions('alice');

      expect(await store.containsSession(addr1), isFalse);
      expect(await store.containsSession(addr2), isFalse);
      expect(await store.containsSession(addrBob), isTrue);
    });

    test('getSubDeviceSessions returns non-default device ids', () async {
      const SignalProtocolAddress addr1 = SignalProtocolAddress('alice', 1);
      const SignalProtocolAddress addr2 = SignalProtocolAddress('alice', 2);
      const SignalProtocolAddress addr3 = SignalProtocolAddress('alice', 3);

      await store.storeSession(addr1, SessionRecord());
      await store.storeSession(addr2, SessionRecord());
      await store.storeSession(addr3, SessionRecord());

      final List<int> subDevices = await store.getSubDeviceSessions('alice');
      expect(subDevices, containsAll(<int>[2, 3]));
      expect(subDevices, isNot(contains(1)));
    });
  });
}
