import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
// The libsignal barrel does not export this one, and it is the type that
// discriminates a post-X3DH MAC failure from a bare lookup miss — so the test
// reaches for it the same way `decryption_service.dart` does, suppression
// included.
// ignore: implementation_imports
import 'package:libsignal_protocol_dart/src/invalid_message_exception.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/src/facade_impl/signal_crypto_event_stream.dart';
import 'package:test/test.dart';

import 'signal_test_helper.dart';

/// AM-1730 — the FRESH-PEER half of the desync reclassification, and the half
/// that regressed.
///
/// Sibling of `decryption_service_ratchet_desync_test.dart`, which covers the
/// case where a session IS present. Here there is none, which is exactly why the
/// recovery was lost: `ratchetDesync` is gated on `containsSession`, false by
/// definition for a first contact, so a poisoned-pool X3DH arrived as
/// `noSession` — a kind AM-1322 deliberately removed from the heal set. Nothing
/// healed until the receiver happened to message the peer first.
///
/// The reproduction is AM-1214's mechanism: Bob's one-time pre-key pool is
/// de-synced, so the public Alice encrypted to does not match the private Bob
/// holds under the same id. X3DH still completes; the inner whisper then fails
/// its MAC.
///
/// AM-1261 (`d279d9fe0`) fixed the cause, so this is latent rather than live —
/// which is the point: the test is the only thing standing between a future
/// re-poisoning and a silent loss of every first contact.
void main() {
  /// The id `signal_test_helper.dart` puts in Bob's bundle. Replacing the
  /// PRIVATE half under that id, after Alice has already processed the bundle
  /// carrying the PUBLIC half, is the pool de-sync.
  ///
  /// If this ever drifts from the helper the poisoning silently does not happen,
  /// decryption SUCCEEDS, and the `throwsA` below fails loudly rather than
  /// passing for the wrong reason.
  const int helperPreKeyId = 31337;

  group('SignalDecryptionService — fresh-peer bundle-desync reclassification (AM-1730)', () {
    test('poisoned one-time pre-key, NO session → BundleDesyncException + kind=bundleDesync', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();

      // Poison the pool: Bob keeps the id but a DIFFERENT private key, so the
      // X3DH Alice built from the published public cannot be reproduced.
      await pair.bobStore.storePreKey(helperPreKeyId, PreKeyRecord(helperPreKeyId, Curve.generateKeyPair()));

      expect(
        await pair.bobStore.containsSession(pair.aliceAddress),
        isFalse,
        reason: 'precondition: Alice is a brand-new peer to Bob — this is what makes ratchetDesync unreachable',
      );

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      // Alice's first message to a peer she has no session with is a
      // PreKeySignalMessage — the X3DH initiator.
      final CiphertextMessage firstBurst = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('first burst')));

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);
      final List<CryptoEvent> events = <CryptoEvent>[];
      eventStream.events.listen(events.add);

      await expectLater(
        () => bobDecryptor.decryptBytes(Uint8List.fromList(firstBurst.serialize()), pair.aliceAddress),
        throwsA(isA<BundleDesyncException>()),
      );

      await Future<void>.delayed(Duration.zero);
      final Iterable<PeerSecureChannelDecryptFailed> failed = events.whereType<PeerSecureChannelDecryptFailed>();
      expect(failed, hasLength(1));
      expect(
        failed.first.kind,
        DecryptFailureKind.bundleDesync,
        reason: 'this is the kind SecureChannelHealService gates on; noSession would mean no recovery at all',
      );

      // A failed X3DH must not leave a half-built session behind — the heal has
      // to be able to rebuild from a fresh bundle.
      expect(await pair.bobStore.containsSession(pair.aliceAddress), isFalse, reason: 'a MAC-failed X3DH stored a session');

      eventStream.dispose();
    });

    test('the marker carries the cause, so the log names the real failure', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();
      await pair.bobStore.storePreKey(helperPreKeyId, PreKeyRecord(helperPreKeyId, Curve.generateKeyPair()));

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final CiphertextMessage firstBurst = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('first burst')));

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);

      Object? thrown;
      try {
        await bobDecryptor.decryptBytes(Uint8List.fromList(firstBurst.serialize()), pair.aliceAddress);
      } catch (e) {
        thrown = e;
      }

      expect(thrown, isA<BundleDesyncException>());
      final BundleDesyncException marker = thrown! as BundleDesyncException;
      // Wrapping must not swallow what libsignal actually said.
      expect(marker.cause, isA<InvalidMessageException>());
      expect(marker.reason, contains('pre-key pool'));
      expect(marker.toString(), contains('BundleDesyncException'));

      eventStream.dispose();
    });

    // ---- S1 / AM-1322 controls: the kinds that must NOT become heal-eligible.
    //
    // These are the reason `bundleDesync` is a separate kind rather than
    // widening `noSession`. Each asserts a shape that reaches the same
    // both-paths-failed branch and must still classify as before.

    test('a bare no-session lookup is NOT reclassified — it stays retryable', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final SessionCipher bobCipher = SessionCipher(pair.bobStore, pair.bobStore, pair.bobStore, pair.bobStore, pair.aliceAddress);

      // Establish, then produce a normal SignalMessage and corrupt its MAC.
      final CiphertextMessage init = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('init')));
      await bobCipher.decrypt(PreKeySignalMessage(init.serialize()));
      final CiphertextMessage ack = await bobCipher.encrypt(Uint8List.fromList(utf8.encode('ack')));
      await aliceCipher.decryptFromSignal(SignalMessage.fromSerialized(ack.serialize()));

      final CiphertextMessage valid = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('content')));
      final Uint8List corrupted = Uint8List.fromList(valid.serialize());
      for (int i = corrupted.length - 5; i < corrupted.length; i++) {
        corrupted[i] = corrupted[i] ^ 0xFF;
      }
      // Drop the session: now the SAME bytes are a wrong-address lookup with no
      // completed X3DH behind them. Nothing proves this ciphertext was ever for
      // us, so healing it would tear down a healthy session and burn a peer OTP.
      await pair.bobStore.deleteSession(pair.aliceAddress);

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);
      final List<CryptoEvent> events = <CryptoEvent>[];
      eventStream.events.listen(events.add);

      await expectLater(() => bobDecryptor.decryptBytes(corrupted, pair.aliceAddress), throwsA(isNot(isA<BundleDesyncException>())));

      await Future<void>.delayed(Duration.zero);
      final Iterable<PeerSecureChannelDecryptFailed> failed = events.whereType<PeerSecureChannelDecryptFailed>();
      expect(failed, hasLength(1));
      expect(
        failed.first.kind,
        isNot(DecryptFailureKind.bundleDesync),
        reason: 'a bare lookup miss must not become heal-eligible (S1 / AM-1322)',
      );

      eventStream.dispose();
    });

    test('a replayed PreKey message stays duplicate — never a desync, never a heal', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalCryptoEventStreamImpl eventStream = SignalCryptoEventStreamImpl();

      final SessionCipher aliceCipher = SessionCipher(pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.aliceStore, pair.bobAddress);
      final CiphertextMessage first = await aliceCipher.encrypt(Uint8List.fromList(utf8.encode('hello')));
      final Uint8List bytes = Uint8List.fromList(first.serialize());

      final SignalDecryptionService bobDecryptor = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: eventStream);

      // First delivery succeeds (healthy pool — no poisoning here).
      final DecryptionResult ok = await bobDecryptor.decryptBytes(bytes, pair.aliceAddress);
      expect(utf8.decode(ok.bytes), 'hello');

      final List<CryptoEvent> events = <CryptoEvent>[];
      eventStream.events.listen(events.add);

      // Re-deliver the identical ciphertext: a benign replay. AM-1322's central
      // finding was that treating this as a broken session destroys a healthy
      // one, so it must not surface as any desync kind.
      await expectLater(() => bobDecryptor.decryptBytes(bytes, pair.aliceAddress), throwsA(isNot(isA<BundleDesyncException>())));

      await Future<void>.delayed(Duration.zero);
      final Iterable<PeerSecureChannelDecryptFailed> failed = events.whereType<PeerSecureChannelDecryptFailed>();
      expect(
        failed.where((PeerSecureChannelDecryptFailed e) => e.kind == DecryptFailureKind.bundleDesync),
        isEmpty,
        reason: 'a replay must never reach the heal path',
      );

      eventStream.dispose();
    });
  });
}
