import 'dart:convert';
import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySenderKeyStore, SignalProtocolStore;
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

  int fetchCount = 0;

  FakePreKeyProvider({
    required IdentityKeyPair identity,
    required ECKeyPair signedPreKeyPair,
    required Uint8List signedPreKeySignature,
    required ECKeyPair oneTimePreKeyPair,
    int signedPreKeyId = kTestSignedPreKeyId,
    int oneTimePreKeyId = kTestOneTimePreKeyId,
  }) : _identity = identity,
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

  ParticipantKeys()
    : identity = generateIdentityKeyPair(),
      signedPreKeyPair = Curve.generateKeyPair(),
      oneTimePreKeyPair = Curve.generateKeyPair(),
      signedPreKeySignature = Uint8List(0) {
    // Can't initialize in initializer list because it depends on other fields.
    // Use the factory instead.
    throw UnsupportedError('Use ParticipantKeys.generate()');
  }

  ParticipantKeys._({
    required this.identity,
    required this.signedPreKeyPair,
    required this.signedPreKeySignature,
    required this.oneTimePreKeyPair,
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
    );
  }

  FakePreKeyProvider buildProvider({int signedPreKeyId = kTestSignedPreKeyId, int oneTimePreKeyId = kTestOneTimePreKeyId}) =>
      FakePreKeyProvider(
        identity: identity,
        signedPreKeyPair: signedPreKeyPair,
        signedPreKeySignature: signedPreKeySignature,
        oneTimePreKeyPair: oneTimePreKeyPair,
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

  // Group messaging (Sender Keys) — one sender-key store per participant.
  late final InMemorySenderKeyStore aliceSenderKeyStore;
  late final InMemorySenderKeyStore bobSenderKeyStore;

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

    aliceEventStream = SignalCryptoEventStreamImpl();
    bobEventStream = SignalCryptoEventStreamImpl();

    aliceSessionService = SignalSessionService(protocolStore: aliceStore);
    bobSessionService = SignalSessionService(protocolStore: bobStore);

    aliceProvider = bobKeys.buildProvider();
    bobProvider = aliceKeys.buildProvider();

    aliceSenderKeyStore = InMemorySenderKeyStore();
    bobSenderKeyStore = InMemorySenderKeyStore();

    final EncryptionPolicy effectivePolicy = policy ?? kTestPolicy;

    aliceCodec = SignalCodec(
      encryptionService: SignalEncryptionService(protocolStore: aliceStore),
      decryptionService: SignalDecryptionService(protocolStore: aliceStore, eventSink: aliceEventStream),
      compressionService: CompressionService(),
      preKeyProvider: alicePreKeyProviderOverride ?? aliceProvider,
      encryptionPolicy: effectivePolicy,
      eventSink: aliceEventStream,
      sessionService: aliceSessionService,
      groupEncryptionService: GroupEncryptionService(senderKeyStore: aliceSenderKeyStore),
      groupDecryptionService: GroupDecryptionService(senderKeyStore: aliceSenderKeyStore),
      skdmService: SkdmService(senderKeyStore: aliceSenderKeyStore),
    );

    bobCodec = SignalCodec(
      encryptionService: SignalEncryptionService(protocolStore: bobStore),
      decryptionService: SignalDecryptionService(protocolStore: bobStore, eventSink: bobEventStream),
      compressionService: CompressionService(),
      preKeyProvider: bobPreKeyProviderOverride ?? bobProvider,
      encryptionPolicy: effectivePolicy,
      eventSink: bobEventStream,
      sessionService: bobSessionService,
      groupEncryptionService: GroupEncryptionService(senderKeyStore: bobSenderKeyStore),
      groupDecryptionService: GroupDecryptionService(senderKeyStore: bobSenderKeyStore),
      skdmService: SkdmService(senderKeyStore: bobSenderKeyStore),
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

  /// Distributes Alice's group Sender Key to Bob: Alice builds her SKDM and Bob
  /// processes it. Must run once before [groupRoundTrip] can decrypt.
  Future<void> distributeAliceGroupKey({String groupId = kTestGroupId}) async {
    final Uint8List skdm = await aliceCodec.buildGroupDistributionMessage(groupId: groupId, selfId: kAlicePeerId);
    await bobCodec.processGroupDistributionMessage(skdm, groupId: groupId, senderId: kAlicePeerId);
  }

  /// Group-encodes [payload] on Alice's side, then group-decodes it on Bob's.
  /// Assumes [distributeAliceGroupKey] has already shared Alice's Sender Key.
  Future<Map<String, dynamic>> groupRoundTrip(Map<String, dynamic> payload, {String groupId = kTestGroupId}) async {
    final String encoded = await aliceCodec.encodeGroup(payload, groupId: groupId, selfId: kAlicePeerId);
    return bobCodec.decodeGroup(encoded, senderId: kAlicePeerId);
  }
}
