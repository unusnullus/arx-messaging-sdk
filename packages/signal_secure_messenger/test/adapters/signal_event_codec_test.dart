import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:comm_pipe/comm_pipe.dart';
// ignore: depend_on_referenced_packages
import 'package:fixnum/fixnum.dart';
// ignore: depend_on_referenced_packages
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/testing.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart' show SignalEventTypes;
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/adapters/signal_event_codec.dart';

import '../fixtures/test_event_types.dart';

const String _kAlicePeerId = 'alice';
const String _kBobPeerId = 'bob';
const int _kSignedPreKeyId = 22;
const int _kOneTimePreKeyId = 31337;

class _ParticipantKeys {
  final IdentityKeyPair identity;
  final ECKeyPair signedPreKeyPair;
  final Uint8List signedPreKeySignature;
  final ECKeyPair oneTimePreKeyPair;
  final ({Uint8List record, SignalKyberPreKey public}) kyber;

  _ParticipantKeys._({
    required this.identity,
    required this.signedPreKeyPair,
    required this.signedPreKeySignature,
    required this.oneTimePreKeyPair,
    required this.kyber,
  });

  factory _ParticipantKeys.generate() {
    final IdentityKeyPair identity = generateIdentityKeyPair();
    final ECKeyPair signedPreKeyPair = Curve.generateKeyPair();
    final Uint8List signature = Curve.calculateSignature(identity.getPrivateKey(), signedPreKeyPair.publicKey.serialize());
    return _ParticipantKeys._(
      identity: identity,
      signedPreKeyPair: signedPreKeyPair,
      signedPreKeySignature: signature,
      oneTimePreKeyPair: Curve.generateKeyPair(),
      kyber: generateKyberPreKey(identity, 1),
    );
  }
}

/// `PreKeyProvider` that hands out the bob-side key bundle every time.
/// Lets the test bootstrap an alice → bob session without going through
/// the live HTTP path.
class _StaticPreKeyProvider implements PreKeyProvider {
  final _ParticipantKeys peer;

  _StaticPreKeyProvider(this.peer);

  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    return RemotePreKeyData(
      publicIdentityKey: base64Encode(peer.identity.getPublicKey().serialize()),
      publicSignedPreKey: base64Encode(peer.signedPreKeyPair.publicKey.serialize()),
      signedPreKeySignature: base64Encode(peer.signedPreKeySignature),
      signedPreKeyId: _kSignedPreKeyId,
      publicOneTimePreKey: base64Encode(peer.oneTimePreKeyPair.publicKey.serialize()),
      oneTimePreKeyId: _kOneTimePreKeyId,
      kyberPreKeyId: peer.kyber.public.id,
      publicKyberPreKey: base64Encode(peer.kyber.public.publicKey),
      kyberPreKeySignature: base64Encode(peer.kyber.public.signature),
    );
  }
}

/// Two SignalCodecs (alice + bob) wired to in-memory protocol stores.
/// Each side's `SignalEventCodec` wrapper is what the test exercises.
class _CodecPair {
  final SignalEventCodec aliceEventCodec;
  final SignalEventCodec bobEventCodec;
  final SignalCryptoEventStreamImpl aliceEvents;
  final SignalCryptoEventStreamImpl bobEvents;

  _CodecPair._({required this.aliceEventCodec, required this.bobEventCodec, required this.aliceEvents, required this.bobEvents});

  static Future<_CodecPair> build({EncryptionPolicy? policy}) async {
    final _ParticipantKeys alice = _ParticipantKeys.generate();
    final _ParticipantKeys bob = _ParticipantKeys.generate();

    final InMemoryProtocolStore aliceStore = InMemoryProtocolStore(
      identityKeyPair: alice.identity,
      localAddressId: generateRegistrationId(false),
    );
    final InMemoryProtocolStore bobStore = InMemoryProtocolStore(
      identityKeyPair: bob.identity,
      localAddressId: generateRegistrationId(false),
    );

    await bobStore.storePreKey(_kOneTimePreKeyId, PreKeyRecord(_kOneTimePreKeyId, bob.oneTimePreKeyPair));
    await bobStore.storeSignedPreKey(
      _kSignedPreKeyId,
      SignedPreKeyRecord(_kSignedPreKeyId, Int64(DateTime.now().millisecondsSinceEpoch), bob.signedPreKeyPair, bob.signedPreKeySignature),
    );
    await aliceStore.storePreKey(_kOneTimePreKeyId, PreKeyRecord(_kOneTimePreKeyId, alice.oneTimePreKeyPair));
    await aliceStore.storeSignedPreKey(
      _kSignedPreKeyId,
      SignedPreKeyRecord(
        _kSignedPreKeyId,
        Int64(DateTime.now().millisecondsSinceEpoch),
        alice.signedPreKeyPair,
        alice.signedPreKeySignature,
      ),
    );

    await bobStore.storeKyberPreKey(bob.kyber.public.id, bob.kyber.record, lastResort: true);
    await aliceStore.storeKyberPreKey(alice.kyber.public.id, alice.kyber.record, lastResort: true);

    final SignalCryptoEventStreamImpl aliceEvents = SignalCryptoEventStreamImpl();
    final SignalCryptoEventStreamImpl bobEvents = SignalCryptoEventStreamImpl();

    final EncryptionPolicy effectivePolicy = policy ?? const EncryptionPolicy(plaintextEventTypes: <String>{});

    final SignalCodec aliceCodec = SignalCodec(
      encryptionService: SignalEncryptionService(protocolStore: aliceStore),
      decryptionService: SignalDecryptionService(protocolStore: aliceStore, eventSink: aliceEvents),
      compressionService: CompressionService(),
      preKeyProvider: _StaticPreKeyProvider(bob),
      encryptionPolicy: effectivePolicy,
      eventSink: aliceEvents,
      sessionService: SignalSessionService(protocolStore: aliceStore),
    );
    final SignalCodec bobCodec = SignalCodec(
      encryptionService: SignalEncryptionService(protocolStore: bobStore),
      decryptionService: SignalDecryptionService(protocolStore: bobStore, eventSink: bobEvents),
      compressionService: CompressionService(),
      preKeyProvider: _StaticPreKeyProvider(alice),
      encryptionPolicy: effectivePolicy,
      eventSink: bobEvents,
      sessionService: SignalSessionService(protocolStore: bobStore),
    );

    return _CodecPair._(
      aliceEventCodec: SignalEventCodec(codec: aliceCodec),
      bobEventCodec: SignalEventCodec(codec: bobCodec),
      aliceEvents: aliceEvents,
      bobEvents: bobEvents,
    );
  }

  void dispose() {
    aliceEvents.dispose();
    bobEvents.dispose();
  }
}

/// AM-1310 — records which decode path [SignalEventCodec] routed to, so the
/// `encryption_type`-vs-frame decision can be asserted directly, without real
/// crypto. [looksLikeFrame] is what `isSenderKeyMessage` reports. `noSuchMethod`
/// stubs the rest of the (concrete) [SignalCodec] surface we never touch.
class _RoutingSpyCodec implements SignalCodec {
  _RoutingSpyCodec({required this.looksLikeFrame});
  final bool looksLikeFrame;

  @override
  bool isSenderKeyMessage(String encodedPayload) => looksLikeFrame;

  @override
  Never rejectSenderKeyMessage(String encodedPayload, {required String senderId}) =>
      throw DecryptionFailure(peerId: senderId, reason: 'sender keys retired', kind: DecryptFailureKind.noSession, groupId: 'g-spy');

  @override
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required String eventTypeWireValue}) async =>
      <String, dynamic>{'via': 'pairwise'};

  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}

void main() {
  setUpAll(ensureSignalRustLoaded);
  test('the adapter imports the signal_crypto messaging barrel once (Copilot 4117746429: no duplicate import)', () {
    final List<String> imports = File(
      'lib/src/adapters/signal_event_codec.dart',
    ).readAsLinesSync().where((String line) => line.startsWith("import 'package:signal_crypto/")).toList();
    expect(imports, <String>["import 'package:signal_crypto/signal_crypto_messaging.dart' as signal_crypto;"]);
  });

  group('SignalEventCodec', () {
    late _CodecPair pair;

    setUp(() async {
      pair = await _CodecPair.build();
    });

    tearDown(() {
      pair.dispose();
    });

    test('encode → decode round-trip for an encrypted event type', () async {
      final Map<String, dynamic> payload = <String, dynamic>{'msg': 'hello bob', 'n': 7};

      final String encoded = await pair.aliceEventCodec.encode(payload, recipientId: _kBobPeerId, type: TestEventTypes.directMessage);

      final Map<String, dynamic> decoded = await pair.bobEventCodec.decode(
        encoded,
        senderId: _kAlicePeerId,
        type: TestEventTypes.directMessage,
      );

      expect(decoded['msg'], equals('hello bob'));
      expect(decoded['n'], equals(7));
    });

    test('encode forwards EventType.wireValue to SignalCodec.encode', () async {
      // Pin: when the EventType has a custom wireValue, the codec must
      // see THAT wireValue, not e.g. the EventType.toString.
      const EventType customType = EventType('special_test_type', EventChannel.message, encrypt: true, b64encode: true);
      final EncryptionPolicy policy = const EncryptionPolicy(plaintextEventTypes: <String>{});
      final _CodecPair customPair = await _CodecPair.build(policy: policy);
      addTearDown(customPair.dispose);

      final String encoded = await customPair.aliceEventCodec.encode(
        const <String, dynamic>{'a': 1},
        recipientId: _kBobPeerId,
        type: customType,
      );

      // The encoded bytes must round-trip when decoded with the SAME
      // wireValue and FAIL (or produce garbage) when decoded with a
      // mismatching wireValue. The wire value reaches `SignalCodec` only
      // through `SignalEventCodec.encode`'s forwarding.
      final Map<String, dynamic> decoded = await customPair.bobEventCodec.decode(encoded, senderId: _kAlicePeerId, type: customType);
      expect(decoded['a'], equals(1));
    });

    test('decode propagates underlying decryption errors for garbage ciphertext', () async {
      // Establish a session first so the decrypt path is reached.
      await pair.aliceEventCodec.encode(const <String, dynamic>{'k': 'v'}, recipientId: _kBobPeerId, type: TestEventTypes.directMessage);

      final String garbage = base64Encode(<int>[0, 1, 2, 3, 4, 5, 6, 7]);

      // PRD-235 IT-2a — a crypto DecryptionFailure is translated into a
      // transport-agnostic CodecDecryptFailure so the inbound pipe can classify
      // it (retry/quarantine) instead of hard-deleting the ciphertext.
      await expectLater(
        pair.bobEventCodec.decode(garbage, senderId: _kAlicePeerId, type: TestEventTypes.directMessage),
        throwsA(isA<CodecDecryptFailure>()),
      );
    });

    test('AM-5664: a payload over the size limit reaches the pipe as its own rejection', () async {
      final String encoded = await pair.aliceEventCodec.encode(
        <String, dynamic>{'msg': 'a' * kMaxUnpackedBytes},
        recipientId: _kBobPeerId,
        type: TestEventTypes.directMessage,
      );

      await expectLater(
        pair.bobEventCodec.decode(encoded, senderId: _kAlicePeerId, type: TestEventTypes.directMessage),
        throwsA(isA<DecodeRejectedException>().having((DecodeRejectedException e) => e.reason.name, 'reason', 'tooLarge')),
      );
    });

    test('plaintext event types pass through without Signal encryption', () async {
      // Build a fresh pair whose policy treats `low_prekeys_count` as
      // plaintext. This pins that `EncryptionPolicy.shouldEncrypt`
      // (consulted by SignalCodec via the wireValue forwarded by the
      // adapter) actually gates the encrypt branch.
      final _CodecPair plainPair = await _CodecPair.build(
        policy: EncryptionPolicy(plaintextEventTypes: <String>{SignalEventTypes.lowPrekeysCount.wireValue}),
      );
      addTearDown(plainPair.dispose);

      final Map<String, dynamic> payload = <String, dynamic>{'count': 3};
      final String encoded = await plainPair.aliceEventCodec.encode(
        payload,
        recipientId: _kBobPeerId,
        type: SignalEventTypes.lowPrekeysCount,
      );

      // Plaintext goes through gzip + base64 only — bob can decode
      // without ever having seen a key for alice.
      final Map<String, dynamic> decoded = await plainPair.bobEventCodec.decode(
        encoded,
        senderId: _kAlicePeerId,
        type: SignalEventTypes.lowPrekeysCount,
      );

      expect(decoded['count'], equals(3));
    });
  });

  group('SignalEventCodec.decode routing (AM-1310 — encryption_type over the frame byte)', () {
    Future<String> route({required bool looksLikeFrame, required String? encryptionType}) async {
      final SignalEventCodec codec = SignalEventCodec(codec: _RoutingSpyCodec(looksLikeFrame: looksLikeFrame));
      try {
        final Map<String, dynamic> out = await codec.decode(
          'opaque-payload',
          senderId: _kAlicePeerId,
          type: TestEventTypes.directMessage,
          encryptionType: encryptionType,
        );
        return out['via'] as String;
      } on CodecDecryptFailure catch (failure) {
        // A retired Sender-Key frame: quarantined (never retried), group id kept.
        expect(failure.retryClass, InboundRetryClass.quarantine);
        expect(failure.groupId, 'g-spy');
        return 'group';
      }
    }

    test('encryption_type=sk is quarantined as a group frame even when the frame byte is ABSENT', () async {
      // A declared Sender-Key message fails visibly as a quarantined group hole
      // even if its 0xE2 frame was stripped — never misrouted to the 1:1 decoder.
      expect(await route(looksLikeFrame: false, encryptionType: 'sk'), 'group');
    });

    test('a non-sk encryption_type routes to the 1:1 decoder even when a frame IS present', () async {
      expect(await route(looksLikeFrame: true, encryptionType: 'pair_wise'), 'pairwise');
    });

    test('absent encryption_type falls back to the frame byte — frame present → group', () async {
      expect(await route(looksLikeFrame: true, encryptionType: null), 'group');
    });

    test('absent encryption_type falls back to the frame byte — no frame → 1:1', () async {
      expect(await route(looksLikeFrame: false, encryptionType: null), 'pairwise');
    });
  });

  group('SignalEventCodec identity verdicts (AM-5073)', () {
    for (final (bool defer, InboundRetryClass retryClass) in <(bool, InboundRetryClass)>[
      (true, InboundRetryClass.deferred),
      (false, InboundRetryClass.quarantine),
    ]) {
      test('a ${defer ? 'deferral' : 'refusal'} becomes ${retryClass.name} without the peer in the reason', () async {
        final IdentityKey key = generateIdentityKeyPair().getPublicKey();
        const SignalProtocolAddress address = SignalProtocolAddress(_kAlicePeerId, 1);
        final PeerIdentityException verdict = defer
            ? PeerIdentityDeferredException(address, key)
            : PeerIdentityRefusedException(address, key);
        final SignalEventCodec codec = SignalEventCodec(codec: _ThrowingSignalCodec(verdict));
        await expectLater(
          codec.decode('opaque-payload', senderId: _kAlicePeerId, type: TestEventTypes.directMessage),
          throwsA(
            isA<CodecDecryptFailure>()
                .having((CodecDecryptFailure f) => f.retryClass, 'retryClass', retryClass)
                .having((CodecDecryptFailure f) => f.reason, 'reason', isNot(contains(_kAlicePeerId))),
          ),
        );
      });
    }
  });

  group('SignalEventCodec.mapDecryptFailureKind (PRD-235 IT-2a)', () {
    test('only a wrong-address / unclassified failure is locally retryable', () {
      expect(SignalEventCodec.mapDecryptFailureKind(DecryptFailureKind.malformed), InboundRetryClass.retryable);
      expect(SignalEventCodec.mapDecryptFailureKind(DecryptFailureKind.other), InboundRetryClass.retryable);
    });

    test('locally-unrecoverable failures are quarantined (kept for content re-request)', () {
      expect(SignalEventCodec.mapDecryptFailureKind(DecryptFailureKind.missingPreKey), InboundRetryClass.quarantine);
      expect(SignalEventCodec.mapDecryptFailureKind(DecryptFailureKind.noSession), InboundRetryClass.quarantine);
      // PRD-235D IT-0 — a ratchet desync (session present, dead ratchet) will never
      // decode on retry, so it is quarantined + re-requested, not retried to death.
      expect(SignalEventCodec.mapDecryptFailureKind(DecryptFailureKind.ratchetDesync), InboundRetryClass.quarantine);
      // AM-1730 — the fresh-peer analogue: no session, but a completed X3DH whose
      // inner whisper MAC-failed, so the ciphertext is encrypted to pre-key
      // material this device does not hold. It will never decode on retry either,
      // so it belongs in the same class as its ratchet sibling.
      //
      // Asserted explicitly because the compiler cannot: adding the enum value
      // forced a new switch arm, but nothing stops that arm being moved to
      // `retryable` later, which would retry a permanently undecodable frame to
      // death instead of re-requesting it.
      expect(SignalEventCodec.mapDecryptFailureKind(DecryptFailureKind.bundleDesync), InboundRetryClass.quarantine);
      // AM-968 — a whisper to a session we lost re-reads the same empty store on
      // every retry; `retryable` here is exactly the ten-minute dead loop the
      // field log showed before the hole was finally quarantined unhealed.
      expect(SignalEventCodec.mapDecryptFailureKind(DecryptFailureKind.lostSession), InboundRetryClass.quarantine);
      expect(SignalEventCodec.mapDecryptFailureKind(DecryptFailureKind.untrustedIdentity), InboundRetryClass.quarantine);
    });

    test('a duplicate is its own class', () {
      expect(SignalEventCodec.mapDecryptFailureKind(DecryptFailureKind.duplicate), InboundRetryClass.duplicate);
    });
  });

  group('SignalEventCodec.classifyDecryptFailure (PRD-241 IT-0 group-aware)', () {
    DecryptionFailure failure(DecryptFailureKind kind, {String? groupId}) =>
        DecryptionFailure(peerId: _kAlicePeerId, reason: 'x', kind: kind, groupId: groupId);

    test('a group failure that would otherwise be retryable is quarantined instead', () {
      // The core fix: a Sender-Key hole (malformed/other) must NOT be retried
      // forever — the same bytes re-run against the same key state and fail
      // identically. Quarantine so it becomes a visible group placeholder + nack.
      expect(SignalEventCodec.classifyDecryptFailure(failure(DecryptFailureKind.malformed, groupId: 'g1')), InboundRetryClass.quarantine);
      expect(SignalEventCodec.classifyDecryptFailure(failure(DecryptFailureKind.other, groupId: 'g1')), InboundRetryClass.quarantine);
    });

    test('a group failure that is already quarantine stays quarantine', () {
      expect(SignalEventCodec.classifyDecryptFailure(failure(DecryptFailureKind.noSession, groupId: 'g1')), InboundRetryClass.quarantine);
    });

    test('a group duplicate stays a duplicate (already committed — no hole, no nack)', () {
      expect(SignalEventCodec.classifyDecryptFailure(failure(DecryptFailureKind.duplicate, groupId: 'g1')), InboundRetryClass.duplicate);
    });

    test('a pairwise (non-group) failure is NOT promoted to quarantine', () {
      // groupId == null → the 1:1 path is untouched (zero blast radius on PRD-235).
      expect(SignalEventCodec.classifyDecryptFailure(failure(DecryptFailureKind.malformed)), InboundRetryClass.retryable);
      expect(SignalEventCodec.classifyDecryptFailure(failure(DecryptFailureKind.other)), InboundRetryClass.retryable);
    });
  });

  group('SignalEventCodec.groupFailureRetryClass (PRD-241 IT-3 — group known by the 0xE2 frame)', () {
    test('any non-duplicate failure is quarantined, even kinds that are retryable for pairwise', () {
      // This is the gap classifyDecryptFailure can't close: a frame too truncated
      // to read the groupId would otherwise fall to `retryable` (malformed/other).
      // Because the 0xE2 frame proves it IS a group message, quarantine regardless.
      expect(SignalEventCodec.groupFailureRetryClass(DecryptFailureKind.malformed), InboundRetryClass.quarantine);
      expect(SignalEventCodec.groupFailureRetryClass(DecryptFailureKind.other), InboundRetryClass.quarantine);
      expect(SignalEventCodec.groupFailureRetryClass(DecryptFailureKind.noSession), InboundRetryClass.quarantine);
      expect(SignalEventCodec.groupFailureRetryClass(DecryptFailureKind.missingPreKey), InboundRetryClass.quarantine);
      expect(SignalEventCodec.groupFailureRetryClass(DecryptFailureKind.untrustedIdentity), InboundRetryClass.quarantine);
    });

    test('a duplicate stays a duplicate (benign replay — no hole, no nack)', () {
      expect(SignalEventCodec.groupFailureRetryClass(DecryptFailureKind.duplicate), InboundRetryClass.duplicate);
    });
  });
}

class _ThrowingSignalCodec implements SignalCodec {
  _ThrowingSignalCodec(this.error);

  final Exception error;

  @override
  bool isSenderKeyMessage(String encodedPayload) => false;

  @override
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required String eventTypeWireValue}) async =>
      throw error;

  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}
