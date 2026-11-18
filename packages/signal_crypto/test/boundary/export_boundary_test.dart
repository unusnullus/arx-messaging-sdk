import 'package:signal_crypto/signal_crypto.dart'
    hide SignalProtocolStore, SignalIdentityKeyStore, SignalPreKeyStore, SignalSenderKeyStore, SignalSessionStore, SignalSignedPreKeyStore;
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/signal_crypto_stores.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:test/test.dart';

void main() {
  group('export boundary', () {
    test('signal_crypto.dart barrel resolves facade types', () {
      expect(EncryptionPolicy, isA<Type>());
      expect(CryptoEvent, isA<Type>());
      expect(PeerSecureChannelRefreshed, isA<Type>());
      expect(PeerSecureChannelReset, isA<Type>());
      expect(PeerSecureChannelDecryptFailed, isA<Type>());
      expect(CryptoEventStream, isA<Type>());
      expect(CryptoEventSink, isA<Type>());
      expect(DecryptionFailure, isA<Type>());
      expect(SessionNotEstablished, isA<Type>());
    });

    test('signal_crypto_lifecycle.dart barrel resolves key manager, file crypto, DTOs', () {
      expect(CryptoKeyManager, isA<Type>());
      expect(SignalCryptoKeyManager, isA<Type>());
      expect(FileCryptoService, isA<Type>());
      expect(SignalFileCryptoService, isA<Type>());
      expect(PreKeyProvider, isA<Type>());
      expect(RegistrationKeyPayload, isA<Type>());
      expect(OneTimePreKeyEntry, isA<Type>());
      expect(PreKeyBatchPayload, isA<Type>());
      expect(RemotePreKeyData, isA<Type>());
      expect(EncryptedFileResult, isA<Type>());
    });

    test('signal_crypto_stores.dart barrel resolves all 6 store interfaces', () {
      expect(SignalProtocolStore, isA<Type>());
      expect(SignalIdentityKeyStore, isA<Type>());
      expect(SignalPreKeyStore, isA<Type>());
      expect(SignalSenderKeyStore, isA<Type>());
      expect(SignalSessionStore, isA<Type>());
      expect(SignalSignedPreKeyStore, isA<Type>());
    });

    test('signal_crypto_codec.dart barrel exports SignalCodec', () {
      expect(SignalCodec, isA<Type>());
    });

    test('EncryptionPolicy is constructible from barrel', () {
      const EncryptionPolicy policy = EncryptionPolicy(plaintextEventTypes: <String>{'seen_message'});
      expect(policy.plaintextEventTypes, isNotEmpty);
    });

    test('exception types are constructible from barrel', () {
      const DecryptionFailure df = DecryptionFailure(peerId: 'p', reason: 'test');
      expect(df.toString(), contains('p'));

      const SessionNotEstablished sne = SessionNotEstablished(peerId: 'q');
      expect(sne.toString(), contains('q'));
    });

    // PRD-SC-01 §C7 — exception `toString()` shape is part of the public
    // surface (logs + crash reports rely on it). Pin both the default
    // empty `reason` and an explicit `reason` so a future refactor that
    // changes the format breaks here, not silently downstream.
    test('SessionNotEstablished.toString has stable shape including default empty reason', () {
      const SessionNotEstablished defaultReason = SessionNotEstablished(peerId: 'peer-1');
      // Default reason is empty string — the format keeps `reason: `
      // followed by nothing, so log scrapers never see a missing field.
      expect(defaultReason.toString(), equals('SessionNotEstablished(peer: peer-1, reason: )'));

      const SessionNotEstablished explicit = SessionNotEstablished(peerId: 'peer-2', reason: 'pre-key fetch failed');
      expect(explicit.toString(), equals('SessionNotEstablished(peer: peer-2, reason: pre-key fetch failed)'));
    });

    test('DecryptionFailure.toString has stable shape', () {
      // PRD-235 IT-0 — `kind` is appended to the pinned shape (defaults to
      // `other`). Additive: log scrapers keying on `peer:`/`reason:` still work.
      const DecryptionFailure df = DecryptionFailure(peerId: 'peer-3', reason: 'mac mismatch');
      expect(df.toString(), equals('DecryptionFailure(peer: peer-3, reason: mac mismatch, kind: other)'));

      const DecryptionFailure typed = DecryptionFailure(peerId: 'peer-4', reason: 'no prekey', kind: DecryptFailureKind.missingPreKey);
      expect(typed.toString(), equals('DecryptionFailure(peer: peer-4, reason: no prekey, kind: missingPreKey)'));
    });

    test('opaque DTOs contain only plain types (compile-time proof)', () {
      const RegistrationKeyPayload regPayload = RegistrationKeyPayload(
        publicIdentityKey: 'base64key',
        publicSignedPreKey: 'base64spk',
        signedPreKeySignature: 'base64sig',
        signedPreKeyId: 1,
        oneTimePreKeys: <OneTimePreKeyEntry>[OneTimePreKeyEntry(id: 0, publicKey: 'base64pk')],
      );
      expect(regPayload.publicIdentityKey, isA<String>());
      expect(regPayload.signedPreKeyId, isA<int>());
      expect(regPayload.oneTimePreKeys.first.publicKey, isA<String>());

      const PreKeyBatchPayload batch = PreKeyBatchPayload(preKeys: <OneTimePreKeyEntry>[]);
      expect(batch.preKeys, isA<List<OneTimePreKeyEntry>>());

      const RemotePreKeyData rpkd = RemotePreKeyData(
        publicIdentityKey: 'a',
        publicSignedPreKey: 'b',
        signedPreKeySignature: 'c',
        signedPreKeyId: 1,
      );
      expect(rpkd.publicOneTimePreKey, isNull);
      expect(rpkd.oneTimePreKeyId, isNull);
    });
  });
}
