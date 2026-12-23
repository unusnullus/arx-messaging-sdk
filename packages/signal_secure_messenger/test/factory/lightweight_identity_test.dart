import 'dart:convert';
import 'dart:typed_data';

import 'package:comm_pipe/comm_pipe.dart' show SingleEventFetcher;
// ignore: depend_on_referenced_packages
import 'package:signal_crypto/signal_types.dart';
import 'package:signal_crypto/signal_crypto.dart' show CompressionService, SignalEncryptionService, SignalSessionService;
import 'package:signal_crypto/testing.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

void main() {
  setUpAll(ensureSignalRustLoaded);
  for (final bool changedIdentity in <bool>[false, true]) {
    test('lightweight preview preserves stored state (changed identity: $changedIdentity)', () async {
      const SignalProtocolAddress alice = SignalProtocolAddress('alice', 1);
      const SignalProtocolAddress bob = SignalProtocolAddress('bob', 1);
      final IdentityKeyPair aliceIdentity = generateIdentityKeyPair();
      final IdentityKeyPair bobIdentity = generateIdentityKeyPair();
      final InMemoryProtocolStore sender = InMemoryProtocolStore(identityKeyPair: aliceIdentity, localAddressId: 100);
      final InMemoryProtocolStore receiver = InMemoryProtocolStore(identityKeyPair: bobIdentity, localAddressId: 200);
      final SignedPreKeyRecord signed = generateSignedPreKey(bobIdentity, 22);
      final PreKeyRecord oneTime = generatePreKeys(42, 1).single;
      await receiver.storeSignedPreKey(22, signed);
      await receiver.storePreKey(42, oneTime);
      final IdentityKey pinned = changedIdentity ? generateIdentityKeyPair().getPublicKey() : aliceIdentity.getPublicKey();
      await receiver.saveIdentity(alice, pinned);
      final SignalKyberPreKey kyber = await publishKyberPreKey(receiver);
      final Uint8List kyberRecord = (await receiver.loadKyberPreKey(kyber.id))!;
      await SignalSessionService(protocolStore: sender).buildSession(
        bob,
        withKyberPreKey(
          PreKeyBundle(
            200,
            1,
            42,
            oneTime.getKeyPair().publicKey,
            22,
            signed.getKeyPair().publicKey,
            signed.signature,
            bobIdentity.getPublicKey(),
          ),
          kyber,
        ),
      );
      final Uint8List compressed = CompressionService().compress(Uint8List.fromList(utf8.encode('{"text":"preview secret"}')));
      final Uint8List encrypted = await SignalEncryptionService(protocolStore: sender).encryptBytes(compressed, bob);
      const EventType eventType = EventType('direct_message', EventChannel.message, encrypt: true, b64encode: true);
      final RawInboundEvent raw = RawInboundEvent(
        id: 'event-1',
        name: eventType.wireValue,
        senderAddr: 'alice',
        timestamp: 123,
        data: base64Encode(utf8.encode(base64Encode(encrypted))),
      );
      final LightweightSecureMessenger messenger = await SecureMessengerFactory.createLightweight(
        appEventTypeRegistry: EventTypeRegistry(<EventType>[eventType]),
        singleEventFetcher: _SingleEvent(raw),
        protocolStore: receiver,
        fetchPreKeys: (String _) async => throw StateError('preview must not fetch new keys'),
      );
      addTearDown(messenger.dispose);

      // A fresh overlay per attempt must neither consume the prekey nor make
      // a refused identity trusted on redelivery.
      for (int attempt = 0; attempt < 2; attempt++) {
        final LightweightDecodeResult? result = await messenger.processInboundEventByUuid(raw.id);
        if (changedIdentity) {
          expect(result, isNull);
        } else {
          expect(result?.decodedPayload, <String, dynamic>{'text': 'preview secret'});
        }
        expect((await receiver.getIdentity(alice))!.serialize(), pinned.serialize());
        expect(await receiver.containsSession(alice), isFalse);
        expect((await receiver.loadPreKey(42)).serialize(), oneTime.serialize());
        expect((await receiver.loadSignedPreKey(22)).serialize(), signed.serialize());
        expect(await receiver.loadKyberPreKey(kyber.id), kyberRecord);
      }
    });
  }
}

class _SingleEvent extends SingleEventFetcher {
  final RawInboundEvent raw;
  _SingleEvent(this.raw);

  @override
  Future<RawInboundEvent?> fetchSingle(String uuid, {Duration timeout = const Duration(seconds: 5)}) async => raw;

  @override
  Future<void> dispose() async {}
}
