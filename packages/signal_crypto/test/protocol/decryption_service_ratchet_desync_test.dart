import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/src/facade_impl/signal_crypto_event_stream.dart';
import 'package:test/test.dart';

import 'signal_test_helper.dart';

/// PRD-235D IT-0 — a genuine SignalMessage that MAC-fails against a session that
/// IS present (ratchet desync) must classify as `ratchetDesync` → quarantine +
/// Layer-B re-request, NOT the fallback's `malformed` → retry-to-death. The
/// discriminator is session presence: the same undecryptable bytes with NO
/// session (the bare-address / wrong-lookup shape) keep their retryable class.
void main() {
  group('SignalDecryptionService — ratchet-desync reclassification (PRD-235D IT-0)', () {
    test('SignalMessage MAC failure WITH a session present → RatchetDesyncException + kind=ratchetDesync', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);

      // Establish a full bidirectional session so bob HAS a receive session for
      // alice and alice's next message is a normal (non-prekey) SignalMessage.
      final CiphertextMessage init = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('init')));
      await bobCipher.decrypt(PreKeySignalMessage(init.serialize()));
      final CiphertextMessage ack = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('ack')));
      await aliceCipher.decryptFromSignal(SignalMessage.fromSerialized(ack.serialize()));

      // A valid SignalMessage whose MAC we corrupt → parses as a SignalMessage but
      // MAC-fails (the DAVID shape), and the PreKey fallback cannot parse it either.
      final CiphertextMessage valid = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('content')));
      final Uint8List corrupted = Uint8List.fromList(valid.serialize());
      for (int i = corrupted.length - 5; i < corrupted.length; i++) {
        corrupted[i] = corrupted[i] ^ 0xFF;
      }

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);
      final List<CryptoEvent> events = <CryptoEvent>[];
      eventStream.events.listen(events.add);

      expect(await pair.bobStore.containsSession(pair.aliceAddress), isTrue, reason: 'precondition: bob has a session with alice');
      await expectLater(() => bobDecryptor.decryptBytes(corrupted, pair.aliceAddress), throwsA(isA<RatchetDesyncException>()));

      await Future<void>.delayed(Duration.zero);
      final Iterable<PeerSecureChannelDecryptFailed> failed = events.whereType<PeerSecureChannelDecryptFailed>();
      expect(failed, hasLength(1));
      expect(failed.first.kind, DecryptFailureKind.ratchetDesync);

      eventStream.dispose();
    });

    test('same corrupted SignalMessage but NO session → NOT ratchetDesync: lostSession instead (AM-968)', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);

      final CiphertextMessage init = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('init')));
      await bobCipher.decrypt(PreKeySignalMessage(init.serialize()));
      final CiphertextMessage ack = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('ack')));
      await aliceCipher.decryptFromSignal(SignalMessage.fromSerialized(ack.serialize()));

      final CiphertextMessage valid = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('content')));
      final Uint8List corrupted = Uint8List.fromList(valid.serialize());
      for (int i = corrupted.length - 5; i < corrupted.length; i++) {
        corrupted[i] = corrupted[i] ^ 0xFF;
      }

      // Drop the session so the SAME undecryptable bytes are now a no-session
      // lookup (the bare-address / wrong-address shape, PRD-235 §1.2). hadSession
      // is false, so IT-0 must NOT reclassify to ratchetDesync — it stays the
      // retryable `malformed` class a redelivery under the right address can fix.
      await pair.bobStore.deleteSession(pair.aliceAddress);

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);
      final List<CryptoEvent> events = <CryptoEvent>[];
      eventStream.events.listen(events.add);

      expect(await pair.bobStore.containsSession(pair.aliceAddress), isFalse, reason: 'precondition: no session');
      await expectLater(() => bobDecryptor.decryptBytes(corrupted, pair.aliceAddress), throwsA(isNot(isA<RatchetDesyncException>())));

      await Future<void>.delayed(Duration.zero);
      final Iterable<PeerSecureChannelDecryptFailed> failed = events.whereType<PeerSecureChannelDecryptFailed>();
      expect(failed, hasLength(1));
      // AM-968 — with no session the MAC cannot be checked; a whisper to a
      // session we lost is `lostSession`, never a desync of a ratchet we lack.
      expect(failed.first.kind, DecryptFailureKind.lostSession);

      eventStream.dispose();
    });
  });
}
