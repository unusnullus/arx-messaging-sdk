import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto_messaging.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

/// AM-2807 (PRD-279J M0.6-a) — `signal_crypto_messaging.dart`, the barrel ARX
/// Web reaches Signal through, exports the group cipher its inbound group path
/// needs (PRD-279J:165): [GroupEncryptionService], [GroupDecryptionService],
/// [SkdmService] and [GroupMessageFrame].
///
/// This file imports no other `signal_crypto` library but `testing.dart` (the
/// in-memory stores), so every name below resolves through the messaging
/// barrel: dropping one of the four exports fails the compile.
void main() {
  const String groupId = 'group-1';
  const String alice = 'alice';

  late SignalCryptoEventStreamImpl events;

  setUp(() => events = SignalCryptoEventStreamImpl());
  tearDown(() => events.dispose());

  /// A codec wired for groups over [senderKeys]. Its pairwise half is never
  /// called: a group message needs no session and no prekey.
  Future<SignalCodec> groupCodec(InMemorySenderKeyStore senderKeys) async {
    final InMemoryProtocolStore store = InMemoryProtocolStore(
      identityKeyPair: await SignalKeyGenerator().generateIdentityKeyPair(),
      localAddressId: 1,
    );
    return SignalCodec(
      encryptionService: SignalEncryptionService(protocolStore: store),
      decryptionService: SignalDecryptionService(protocolStore: store, eventSink: events),
      compressionService: CompressionService(),
      preKeyProvider: _NoPreKeys(),
      encryptionPolicy: const EncryptionPolicy(plaintextEventTypes: <String>{}),
      eventSink: events,
      sessionService: SignalSessionService(protocolStore: store),
      groupEncryptionService: GroupEncryptionService(senderKeyStore: senderKeys),
      groupDecryptionService: GroupDecryptionService(senderKeyStore: senderKeys),
      skdmService: SkdmService(senderKeyStore: senderKeys),
    );
  }

  test('the group cipher round-trips through the messaging barrel: the SKDM, encodeGroup, the frame, decodeGroup', () async {
    final SignalCodec sender = await groupCodec(InMemorySenderKeyStore());
    final SignalCodec receiver = await groupCodec(InMemorySenderKeyStore());
    final Uint8List skdm = await sender.buildGroupDistributionMessage(groupId: groupId, selfId: alice);
    await receiver.processGroupDistributionMessage(skdm, groupId: groupId, senderId: alice);

    final Map<String, dynamic> payload = <String, dynamic>{'text': 'hello group', 'n': 42};
    final String encoded = await sender.encodeGroup(payload, groupId: groupId, selfId: alice);

    final GroupMessageFrame frame = GroupMessageFrame.fromBytes(base64Decode(encoded));
    expect(frame.groupId, groupId, reason: 'the group id travels in the clear, in front of the ciphertext');
    expect(receiver.isSenderKeyMessage(encoded), isTrue);
    expect(await receiver.decodeGroup(encoded, senderId: alice), payload);
  });

  test('an empty sender key store refuses with DecryptionFailure(noSession), the group id set from the frame', () async {
    final SignalCodec sender = await groupCodec(InMemorySenderKeyStore());
    final SignalCodec stranger = await groupCodec(InMemorySenderKeyStore());
    // The sender creates its Sender Key (the SKDM it would distribute), which
    // never reaches the stranger.
    await sender.buildGroupDistributionMessage(groupId: groupId, selfId: alice);
    final String encoded = await sender.encodeGroup(<String, dynamic>{'text': 'hello group'}, groupId: groupId, selfId: alice);

    await expectLater(
      stranger.decodeGroup(encoded, senderId: alice),
      throwsA(
        isA<DecryptionFailure>()
            .having((DecryptionFailure failure) => failure.kind, 'kind', DecryptFailureKind.noSession)
            .having((DecryptionFailure failure) => failure.groupId, 'groupId', groupId)
            .having((DecryptionFailure failure) => failure.peerId, 'peerId', alice),
      ),
    );
  });
}

/// The pairwise half's prekey source, which a group message never reaches.
final class _NoPreKeys implements PreKeyProvider {
  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) => throw StateError('a group message fetches no prekeys');
}
