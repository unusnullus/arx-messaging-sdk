import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto_messaging.dart';
import 'package:signal_crypto/src/persistence/cypher_key_entity.dart' show CypherKeyType;
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';


/// AM-1809 — Sender Keys are retired. A Sender-Key group frame from an older
/// client can no longer be decrypted: [SignalCodec.rejectSenderKeyMessage] types
/// it as an undecryptable group failure (quarantine, never a crash or a silent
/// drop) and carries the cleartext group id for the host's content nack.
void main() {
  setUpAll(ensureSignalRustLoaded);
  const String groupId = 'group-1';
  const String alice = 'alice';

  late SignalCryptoEventStreamImpl events;

  setUp(() => events = SignalCryptoEventStreamImpl());
  tearDown(() => events.dispose());

  Future<SignalCodec> codec() async {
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
    );
  }

  String frame(String id) => base64Encode(GroupMessageFrame(groupId: id, ciphertext: Uint8List.fromList(<int>[1, 2, 3])).toBytes());

  test('a framed Sender-Key blob is recognised and refused with DecryptionFailure(noSession) carrying the group id', () async {
    final SignalCodec c = await codec();
    final String encoded = frame(groupId);
    expect(c.isSenderKeyMessage(encoded), isTrue);
    expect(
      () => c.rejectSenderKeyMessage(encoded, senderId: alice),
      throwsA(
        isA<DecryptionFailure>()
            .having((DecryptionFailure f) => f.kind, 'kind', DecryptFailureKind.noSession)
            .having((DecryptionFailure f) => f.groupId, 'groupId', groupId)
            .having((DecryptionFailure f) => f.peerId, 'peerId', alice),
      ),
    );
  });

  test('an unreadable frame still fails as a typed DecryptionFailure, with no group id', () async {
    final SignalCodec c = await codec();
    expect(
      () => c.rejectSenderKeyMessage('not-base64!!', senderId: alice),
      throwsA(isA<DecryptionFailure>().having((DecryptionFailure f) => f.groupId, 'groupId', isNull)),
    );
  });

  test('plaintext JSON and pairwise-looking bytes are not Sender-Key messages', () async {
    final SignalCodec c = await codec();
    expect(c.isSenderKeyMessage('{"a":1}'), isFalse);
    expect(c.isSenderKeyMessage(base64Encode(<int>[0x33, 1, 2])), isFalse);
    expect(c.isSenderKeyMessage(''), isFalse);
  });

  test('the retired SENDER_KEY row type is still parsed so existing rows stay readable', () {
    expect(CypherKeyType.tryFromValue('SENDER_KEY'), CypherKeyType.senderKey);
  });
}

final class _NoPreKeys implements PreKeyProvider {
  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) => throw StateError('no prekeys');
}
