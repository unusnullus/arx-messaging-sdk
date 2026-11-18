import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/src/facade_impl/signal_crypto_event_stream.dart';
import 'package:test/test.dart';

import 'signal_test_helper.dart';

void main() {
  group('SignalDecryptionService — detection fix', () {
    test('PreKeySignalMessage detected via typed exception and emits refresh event', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final Uint8List plaintext = Uint8List.fromList(utf8.encode('pre-key hello'));
      final CiphertextMessage encrypted = await aliceCipher.encrypt(plaintext);

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);

      final List<CryptoEvent> emittedEvents = <CryptoEvent>[];
      eventStream.events.listen(emittedEvents.add);

      final DecryptionResult result = await bobDecryptor.decryptBytes(encrypted.serialize(), pair.aliceAddress);

      expect(String.fromCharCodes(result.bytes), equals('pre-key hello'));
      expect(result.sessionRegenerated, isTrue);
      expect(result.senderRegistrationId, equals('alice'));

      await Future<void>.delayed(Duration.zero);
      expect(emittedEvents, hasLength(1));
      expect(emittedEvents.first, isA<PeerSecureChannelRefreshed>());
      expect((emittedEvents.first as PeerSecureChannelRefreshed).peerId, equals('alice'));

      eventStream.dispose();
    });

    test('SignalMessage does not emit refresh event', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);

      final CiphertextMessage firstMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('init')));
      await bobCipher.decrypt(PreKeySignalMessage(firstMsg.serialize()));

      final CiphertextMessage bobReply = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('ack')));
      await aliceCipher.decryptFromSignal(SignalMessage.fromSerialized(bobReply.serialize()));

      final CiphertextMessage secondMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('regular message')));

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);

      final List<CryptoEvent> emittedEvents = <CryptoEvent>[];
      eventStream.events.listen(emittedEvents.add);

      final DecryptionResult result = await bobDecryptor.decryptBytes(secondMsg.serialize(), pair.aliceAddress);

      expect(String.fromCharCodes(result.bytes), equals('regular message'));
      expect(result.sessionRegenerated, isFalse);

      await Future<void>.delayed(Duration.zero);
      expect(emittedEvents, isEmpty);

      eventStream.dispose();
    });

    test('corrupted ciphertext throws and emits PeerSecureChannelDecryptFailed (PRD-203)', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);

      final CiphertextMessage firstMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('init')));
      await bobCipher.decrypt(PreKeySignalMessage(firstMsg.serialize()));
      final CiphertextMessage bobReply = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('ack')));
      await aliceCipher.decryptFromSignal(SignalMessage.fromSerialized(bobReply.serialize()));

      final CiphertextMessage validMsg = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('test')));
      final Uint8List corrupted = Uint8List.fromList(validMsg.serialize());
      for (int i = corrupted.length - 5; i < corrupted.length; i++) {
        corrupted[i] = corrupted[i] ^ 0xFF;
      }

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);

      final List<CryptoEvent> emittedEvents = <CryptoEvent>[];
      eventStream.events.listen(emittedEvents.add);

      await expectLater(() => bobDecryptor.decryptBytes(corrupted, pair.aliceAddress), throwsA(anything));

      await Future<void>.delayed(Duration.zero);
      // PRD-203 — terminal decrypt failure emits exactly one heal trigger.
      expect(emittedEvents.whereType<PeerSecureChannelDecryptFailed>(), hasLength(1));
      expect((emittedEvents.whereType<PeerSecureChannelDecryptFailed>().first).peerId, equals('alice'));

      eventStream.dispose();
    });

    test('event sink is optional (backward compat)', () async {
      final SignalSessionPair pair = await createSessionPair();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final Uint8List plaintext = Uint8List.fromList(utf8.encode('no sink'));
      final CiphertextMessage encrypted = await aliceCipher.encrypt(plaintext);

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore);

      final DecryptionResult result = await bobDecryptor.decryptBytes(encrypted.serialize(), pair.aliceAddress);

      expect(String.fromCharCodes(result.bytes), equals('no sink'));
      expect(result.sessionRegenerated, isTrue);
    });
  });
}
