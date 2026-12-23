import 'dart:convert';
import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/testing.dart';

const int kTestSignedPreKeyId = 22;
const int kTestOneTimePreKeyId = 31337;
const String kAlicePeerId = 'alice';
const String kBobPeerId = 'bob';
const String kTestGroupId = 'group-1';
const String kEncryptedWireValue = 'direct_message';
const String kPlaintextWireValue = 'message_ack';

const EncryptionPolicy kTestPolicy = EncryptionPolicy(plaintextEventTypes: <String>{kPlaintextWireValue});

class FakePreKeyProvider implements PreKeyProvider {
  final IdentityKeyPair _identity;
  final ECKeyPair _signedPreKeyPair;
  final Uint8List _signedPreKeySignature;
  final ECKeyPair _oneTimePreKeyPair;
  final int _signedPreKeyId;
  final int _oneTimePreKeyId;
  final ({Uint8List record, SignalKyberPreKey public}) _kyber;

  int fetchCount = 0;

  FakePreKeyProvider({
    required IdentityKeyPair identity,
    required ECKeyPair signedPreKeyPair,
    required Uint8List signedPreKeySignature,
    required ECKeyPair oneTimePreKeyPair,
    required ({Uint8List record, SignalKyberPreKey public}) kyber,
    int signedPreKeyId = kTestSignedPreKeyId,
    int oneTimePreKeyId = kTestOneTimePreKeyId,
  }) : _kyber = kyber,
       _identity = identity,
       _signedPreKeyPair = signedPreKeyPair,
       _signedPreKeySignature = signedPreKeySignature,
       _oneTimePreKeyPair = oneTimePreKeyPair,
       _signedPreKeyId = signedPreKeyId,
       _oneTimePreKeyId = oneTimePreKeyId;

  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    fetchCount++;
    return RemotePreKeyData(
      publicIdentityKey: base64Encode(_identity.getPublicKey().serialize()),
      publicSignedPreKey: base64Encode(_signedPreKeyPair.publicKey.serialize()),
      signedPreKeySignature: base64Encode(_signedPreKeySignature),
      signedPreKeyId: _signedPreKeyId,
      publicOneTimePreKey: base64Encode(_oneTimePreKeyPair.publicKey.serialize()),
      oneTimePreKeyId: _oneTimePreKeyId,
      kyberPreKeyId: _kyber.public.id,
      publicKyberPreKey: base64Encode(_kyber.public.publicKey),
      kyberPreKeySignature: base64Encode(_kyber.public.signature),
    );
  }
}

class FailingPreKeyProvider implements PreKeyProvider {
  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    throw Exception('network error');
  }
}

/// Holds key material for one participant (Alice or Bob).
class ParticipantKeys {
  final IdentityKeyPair identity;
  final ECKeyPair signedPreKeyPair;
  final Uint8List signedPreKeySignature;
  final ECKeyPair oneTimePreKeyPair;
  final ({Uint8List record, SignalKyberPreKey public}) kyber;

  ParticipantKeys()
    : identity = generateIdentityKeyPair(),
      signedPreKeyPair = Curve.generateKeyPair(),
      oneTimePreKeyPair = Curve.generateKeyPair(),
      signedPreKeySignature = Uint8List(0),
      kyber = (record: Uint8List(0), public: SignalKyberPreKey(id: 0, publicKey: Uint8List(0), signature: Uint8List(0))) {
    // Can't initialize in initializer list because it depends on other fields.
    // Use the factory instead.
    throw UnsupportedError('Use ParticipantKeys.generate()');
  }

  ParticipantKeys._({
    required this.identity,
    required this.signedPreKeyPair,
    required this.signedPreKeySignature,
    required this.oneTimePreKeyPair,
    required this.kyber,
  });

  factory ParticipantKeys.generate() {
    final IdentityKeyPair identity = generateIdentityKeyPair();
    final ECKeyPair signedPreKeyPair = Curve.generateKeyPair();
    final Uint8List signedPreKeySignature = Curve.calculateSignature(identity.getPrivateKey(), signedPreKeyPair.publicKey.serialize());
    final ECKeyPair oneTimePreKeyPair = Curve.generateKeyPair();
    return ParticipantKeys._(
      identity: identity,
      signedPreKeyPair: signedPreKeyPair,
      signedPreKeySignature: signedPreKeySignature,
      oneTimePreKeyPair: oneTimePreKeyPair,
      kyber: generateKyberPreKey(identity, 1),
    );
  }

  FakePreKeyProvider buildProvider({int signedPreKeyId = kTestSignedPreKeyId, int oneTimePreKeyId = kTestOneTimePreKeyId}) =>
      FakePreKeyProvider(
        identity: identity,
        signedPreKeyPair: signedPreKeyPair,
        signedPreKeySignature: signedPreKeySignature,
        oneTimePreKeyPair: oneTimePreKeyPair,
        kyber: kyber,
        signedPreKeyId: signedPreKeyId,
        oneTimePreKeyId: oneTimePreKeyId,
      );
}

/// Full codec test environment with Alice → Bob communication.
class CodecTestEnv {
  late final InMemoryProtocolStore aliceStore;
  late final InMemoryProtocolStore bobStore;
  late final ParticipantKeys aliceKeys;
  late final ParticipantKeys bobKeys;

  late final SignalCryptoEventStreamImpl aliceEventStream;
  late final SignalCryptoEventStreamImpl bobEventStream;
  late final SignalSessionService aliceSessionService;
  late final SignalSessionService bobSessionService;

  late FakePreKeyProvider aliceProvider;
  late FakePreKeyProvider bobProvider;

  late SignalCodec aliceCodec;
  late SignalCodec bobCodec;

  CodecTestEnv();

  Future<void> setUp({
    EncryptionPolicy? policy,
    PreKeyProvider? alicePreKeyProviderOverride,
    PreKeyProvider? bobPreKeyProviderOverride,
    bool bobAcceptUncompressedPayloads = false,
    LogFn? onLog,
  }) async {
    aliceKeys = ParticipantKeys.generate();
    bobKeys = ParticipantKeys.generate();

    aliceStore = InMemoryProtocolStore(identityKeyPair: aliceKeys.identity, localAddressId: generateRegistrationId(false));

    bobStore = InMemoryProtocolStore(identityKeyPair: bobKeys.identity, localAddressId: generateRegistrationId(false));

    await bobStore.storePreKey(kTestOneTimePreKeyId, PreKeyRecord(kTestOneTimePreKeyId, bobKeys.oneTimePreKeyPair));
    await bobStore.storeSignedPreKey(
      kTestSignedPreKeyId,
      SignedPreKeyRecord(
        kTestSignedPreKeyId,
        Int64(DateTime.now().millisecondsSinceEpoch),
        bobKeys.signedPreKeyPair,
        bobKeys.signedPreKeySignature,
      ),
    );

    await aliceStore.storePreKey(kTestOneTimePreKeyId, PreKeyRecord(kTestOneTimePreKeyId, aliceKeys.oneTimePreKeyPair));
    await aliceStore.storeSignedPreKey(
      kTestSignedPreKeyId,
      SignedPreKeyRecord(
        kTestSignedPreKeyId,
        Int64(DateTime.now().millisecondsSinceEpoch),
        aliceKeys.signedPreKeyPair,
        aliceKeys.signedPreKeySignature,
      ),
    );

    await bobStore.storeKyberPreKey(bobKeys.kyber.public.id, bobKeys.kyber.record, lastResort: true);
    await aliceStore.storeKyberPreKey(aliceKeys.kyber.public.id, aliceKeys.kyber.record, lastResort: true);

    aliceEventStream = SignalCryptoEventStreamImpl(onLog: onLog);
    bobEventStream = SignalCryptoEventStreamImpl(onLog: onLog);

    aliceSessionService = SignalSessionService(protocolStore: aliceStore, onLog: onLog);
    bobSessionService = SignalSessionService(protocolStore: bobStore, onLog: onLog);

    aliceProvider = bobKeys.buildProvider();
    bobProvider = aliceKeys.buildProvider();

    final EncryptionPolicy effectivePolicy = policy ?? kTestPolicy;

    aliceCodec = SignalCodec(
      onLog: onLog,
      encryptionService: SignalEncryptionService(protocolStore: aliceStore, onLog: onLog),
      decryptionService: SignalDecryptionService(protocolStore: aliceStore, eventSink: aliceEventStream, onLog: onLog),
      compressionService: CompressionService(),
      preKeyProvider: alicePreKeyProviderOverride ?? aliceProvider,
      encryptionPolicy: effectivePolicy,
      eventSink: aliceEventStream,
      sessionService: aliceSessionService,
    );

    bobCodec = SignalCodec(
      onLog: onLog,
      encryptionService: SignalEncryptionService(protocolStore: bobStore, onLog: onLog),
      decryptionService: SignalDecryptionService(protocolStore: bobStore, eventSink: bobEventStream, onLog: onLog),
      compressionService: CompressionService(),
      preKeyProvider: bobPreKeyProviderOverride ?? bobProvider,
      encryptionPolicy: effectivePolicy,
      eventSink: bobEventStream,
      sessionService: bobSessionService,
      acceptUncompressedPayloads: bobAcceptUncompressedPayloads,
    );
  }

  void tearDown() {
    aliceEventStream.dispose();
    bobEventStream.dispose();
  }

  /// Encodes on Alice's side for Bob, then decodes on Bob's side from Alice.
  Future<Map<String, dynamic>> roundTrip(Map<String, dynamic> payload, {String eventType = kEncryptedWireValue}) async {
    final String encoded = await aliceCodec.encode(payload, recipientId: kBobPeerId, eventTypeWireValue: eventType);
    return bobCodec.decode(encoded, senderId: kAlicePeerId, eventTypeWireValue: eventType);
  }
}
