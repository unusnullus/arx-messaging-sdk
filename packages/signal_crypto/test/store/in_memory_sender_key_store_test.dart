import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySenderKeyStore;
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

void main() {
  const SignalProtocolAddress sender = SignalProtocolAddress('alice', 1);
  const SenderKeyName name = SenderKeyName('group-1', sender);

  late InMemorySenderKeyStore store;

  setUp(() {
    store = InMemorySenderKeyStore();
  });

  group('InMemorySenderKeyStore', () {
    test('stores and loads a sender key record', () async {
      final SenderKeyRecord record = await buildPopulatedSenderKeyRecord(name);

      await store.storeSenderKey(name, record);
      final SenderKeyRecord loaded = await store.loadSenderKey(name);

      expect(loaded.serialize(), equals(record.serialize()));
      expect(loaded.isEmpty, isFalse);
    });

    test('loadSenderKey returns a fresh empty record for an unknown name', () async {
      final SenderKeyRecord loaded = await store.loadSenderKey(name);

      expect(loaded.isEmpty, isTrue);
    });

    test('containsSenderKey reflects stored state', () async {
      expect(await store.containsSenderKey(name), isFalse);

      await store.storeSenderKey(name, await buildPopulatedSenderKeyRecord(name));
      expect(await store.containsSenderKey(name), isTrue);
    });

    test('deleteSenderKey removes the record', () async {
      await store.storeSenderKey(name, await buildPopulatedSenderKeyRecord(name));

      await store.deleteSenderKey(name);

      expect(await store.containsSenderKey(name), isFalse);
      expect((await store.loadSenderKey(name)).isEmpty, isTrue);
    });

    test('records are isolated by group id and sender device', () async {
      const SenderKeyName otherGroup = SenderKeyName('group-2', sender);
      const SenderKeyName otherDevice = SenderKeyName('group-1', SignalProtocolAddress('alice', 2));

      await store.storeSenderKey(name, await buildPopulatedSenderKeyRecord(name));

      // Same sender, different group → not present.
      expect(await store.containsSenderKey(otherGroup), isFalse);
      // Same group, different device → not present.
      expect(await store.containsSenderKey(otherDevice), isFalse);
      // Original is untouched.
      expect(await store.containsSenderKey(name), isTrue);
    });
  });
}
