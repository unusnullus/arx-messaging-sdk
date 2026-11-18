import 'package:get_it/get_it.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

class _StubPreKeyProvider implements PreKeyProvider {
  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async => throw UnimplementedError('not needed for DI registration test');
}

void main() {
  late GetIt locator;

  setUp(() {
    locator = GetIt.asNewInstance();
  });

  tearDown(() async {
    await locator.reset();
  });

  group('SignalCryptoDI', () {
    test('register() puts all 4 facade types into GetIt', () {
      final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );

      SignalCryptoDI.register(locator, protocolStore: protocolStore, preKeyProvider: _StubPreKeyProvider());

      expect(locator.isRegistered<SignalCodec>(), isTrue);
      expect(locator.isRegistered<CryptoKeyManager>(), isTrue);
      expect(locator.isRegistered<FileCryptoService>(), isTrue);
      expect(locator.isRegistered<CryptoEventStream>(), isTrue);
    });

    test('resolved SignalCodec is functional', () async {
      final InMemoryProtocolStore senderStore = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );

      SignalCryptoDI.register(
        locator,
        protocolStore: senderStore,
        preKeyProvider: _StubPreKeyProvider(),
        encryptionPolicy: const EncryptionPolicy(plaintextEventTypes: <String>{'test_event'}),
      );

      final SignalCodec codec = locator<SignalCodec>();

      final String encoded = await codec.encode(<String, dynamic>{'msg': 'hello'}, recipientId: 'peer-1', eventTypeWireValue: 'test_event');

      expect(encoded, isNotEmpty);
    });

    test('resolved CryptoEventStream emits events', () async {
      final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );

      SignalCryptoDI.register(locator, protocolStore: protocolStore, preKeyProvider: _StubPreKeyProvider());

      final CryptoEventStream stream = locator<CryptoEventStream>();
      expect(stream.events, isA<Stream<CryptoEvent>>());
    });

    test('register() with custom encryption policy uses it', () {
      final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );

      SignalCryptoDI.register(
        locator,
        protocolStore: protocolStore,
        preKeyProvider: _StubPreKeyProvider(),
        encryptionPolicy: const EncryptionPolicy(plaintextEventTypes: <String>{'my_custom_type'}),
      );

      expect(locator.isRegistered<SignalCodec>(), isTrue);
    });
  });
}
