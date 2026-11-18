import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySenderKeyStore;
import 'package:signal_crypto/signal_crypto_stores.dart';
import 'package:test/test.dart';

/// In-memory [SignalSenderKeyStore] that counts mutating calls so the test can
/// assert the buffering overlay never writes through to the real store.
class _RecordingSenderKeyStore extends SignalSenderKeyStore {
  final Map<String, SenderKeyRecord> store = <String, SenderKeyRecord>{};
  int storeCalls = 0;
  int deleteCalls = 0;

  @override
  Future<SenderKeyRecord> loadSenderKey(SenderKeyName senderKeyName) async => store[senderKeyName.serialize()] ?? SenderKeyRecord();

  @override
  Future<void> storeSenderKey(SenderKeyName senderKeyName, SenderKeyRecord record) async {
    storeCalls++;
    store[senderKeyName.serialize()] = record;
  }

  @override
  Future<bool> containsSenderKey(SenderKeyName senderKeyName) async => store.containsKey(senderKeyName.serialize());

  @override
  Future<void> deleteSenderKey(SenderKeyName senderKeyName) async {
    deleteCalls++;
    store.remove(senderKeyName.serialize());
  }
}

void main() {
  const SenderKeyName name = SenderKeyName('group-1', SignalProtocolAddress('alice', 1));

  late _RecordingSenderKeyStore underlying;
  late BufferingSenderKeyStore buffering;

  setUp(() {
    underlying = _RecordingSenderKeyStore();
    buffering = BufferingSenderKeyStore(underlying);
  });

  test('reads fall through to the underlying store', () async {
    final SenderKeyRecord persisted = SenderKeyRecord();
    underlying.store[name.serialize()] = persisted;

    expect(await buffering.loadSenderKey(name), same(persisted));
    expect(await buffering.containsSenderKey(name), isTrue);
  });

  test('writes are buffered and never reach the underlying store', () async {
    final SenderKeyRecord persisted = SenderKeyRecord();
    underlying.store[name.serialize()] = persisted;

    final SenderKeyRecord overlaid = SenderKeyRecord();
    await buffering.storeSenderKey(name, overlaid);

    // The overlay wins for subsequent reads through the buffering store...
    expect(await buffering.loadSenderKey(name), same(overlaid));
    // ...but the underlying store is left exactly as it was — this is what
    // keeps the notification preview decode from advancing the sender-key chain
    // and breaking the main app's real decode of the same message.
    expect(underlying.storeCalls, equals(0));
    expect(underlying.store[name.serialize()], same(persisted));
  });

  test('deletes are buffered — hidden from the overlay but kept underlying', () async {
    final SenderKeyRecord persisted = SenderKeyRecord();
    underlying.store[name.serialize()] = persisted;

    await buffering.deleteSenderKey(name);

    expect(await buffering.containsSenderKey(name), isFalse);
    expect(underlying.deleteCalls, equals(0));
    expect(await underlying.containsSenderKey(name), isTrue);
  });
}
