// AM-5301 — the plaintext is handed over inside the transaction that settles the
// key it was opened with, so an end in between leaves the key unused.
import 'dart:convert';
import 'dart:io' show gzip;
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_messaging.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import '../test_helpers.dart';

const SignalProtocolAddress _alice = SignalProtocolAddress('alice', kSignalDeviceId);
const SignalProtocolAddress _bob = SignalProtocolAddress('bob', kSignalDeviceId);

typedef _Device = ({SqliteProtocolStore store, SignalKeyDatabase db, RegistrationKeyPayload registration, PreKeyBatchPayload batch});

Future<_Device> _device() async {
  final SignalKeyDatabase db = await openTestDatabase();
  addTearDown(db.close);
  final SqliteProtocolStore store = SqliteProtocolStore(dao: db.dao, localRegistrationId: 7);
  final SignalCryptoKeyManager keys = SignalCryptoKeyManager(
    keyGenerator: SignalKeyGenerator(),
    protocolStore: store,
    kyberEnabled: () => true,
  );
  final RegistrationKeyPayload registration = await keys.generateRegistrationKeys();
  await keys.commitRegistrationKeys(registration, 'self');
  final PreKeyBatchPayload batch = await keys.generatePreKeyBatch(count: 2);
  await keys.commitPreKeyBatch(batch);
  return (store: store, db: db, registration: registration, batch: batch);
}

Future<void> _startSession(_Device from, _Device to) => SignalSessionService(protocolStore: from.store).buildSession(
  _bob,
  PreKeyBundleBuilder().buildFromRemoteData(
    peerId: 'bob',
    data: RemotePreKeyData(
      publicIdentityKey: to.registration.publicIdentityKey,
      publicSignedPreKey: to.registration.publicSignedPreKey,
      signedPreKeySignature: to.registration.signedPreKeySignature,
      signedPreKeyId: to.registration.signedPreKeyId,
      publicOneTimePreKey: to.registration.oneTimePreKeys.first.publicKey,
      oneTimePreKeyId: to.registration.oneTimePreKeys.first.id,
      kyberPreKeyId: to.batch.kyberPreKeys.first.id,
      publicKyberPreKey: to.batch.kyberPreKeys.first.publicKey,
      kyberPreKeySignature: to.batch.kyberPreKeys.first.signature,
    ),
  ),
);

class _Events implements CryptoEventSink {
  final List<CryptoEvent> added = <CryptoEvent>[];

  @override
  void add(CryptoEvent event) => added.add(event);

  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}

class _NoPreKeys implements PreKeyProvider {
  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}

class _Ended implements Exception {}

void main() {
  late _Device alice;
  late _Device bob;
  late _Events events;
  late SignalDecryptionService opener;

  setUp(() async {
    alice = await _device();
    bob = await _device();
    await _startSession(alice, bob);
    events = _Events();
    opener = SignalDecryptionService(protocolStore: bob.store, eventSink: events);
  });

  Future<Uint8List> write(int value) =>
      SignalEncryptionService(protocolStore: alice.store).encryptBytes(Uint8List.fromList(<int>[value]), _bob);
  Future<List<int>> read(Uint8List bytes) async => (await opener.decryptBytes(bytes, _alice)).bytes;
  Future<void> readAndEnd(Uint8List bytes) =>
      expectLater(opener.decryptBytes(bytes, _alice, beforeCommit: (_) => throw _Ended()), throwsA(isA<_Ended>()));

  test('it gets the plaintext, and afterwards the key is used', () async {
    final Uint8List first = await write(1);
    final List<int> seen = <int>[];
    await opener.decryptBytes(first, _alice, beforeCommit: (Uint8List plaintext) async => seen.addAll(plaintext));
    expect(seen, <int>[1]);
    await expectLater(read(first), throwsA(isA<DuplicateMessageException>()));
  });

  test('an end in it leaves a first message, its prekeys and the session as they were, and tells nobody', () async {
    final Uint8List first = await write(1);
    final int before = await bob.store.countPreKeys();
    await readAndEnd(first);
    expect(await bob.store.countPreKeys(), before);
    expect(await bob.store.containsSession(_alice), isFalse);
    expect(await bob.store.getIdentity(_alice), isNull);
    expect(events.added, isEmpty);
    expect(await read(first), <int>[1]);
  });

  test('messages after one whose key was left unused open all the same, and it as well', () async {
    expect(await read(await write(1)), <int>[1]);
    final List<Uint8List> more = <Uint8List>[for (int i = 2; i < 6; i++) await write(i)];
    await readAndEnd(more[0]);
    expect(await read(more[1]), <int>[3]);
    await readAndEnd(more[2]);
    expect(await read(more[3]), <int>[5]);
    expect(await read(more[2]), <int>[4]);
    expect(await read(more[0]), <int>[2]);
  });

  test('the next message starts the session when the first one was left unused, and the answer is understood', () async {
    await readAndEnd(await write(1));
    expect(await read(await write(2)), <int>[2]);
    final Uint8List answer = await SignalEncryptionService(protocolStore: bob.store).encryptBytes(Uint8List.fromList(<int>[9]), _alice);
    expect((await SignalDecryptionService(protocolStore: alice.store).decryptBytes(answer, _bob)).bytes, <int>[9]);
  });

  test('it is not reached by a message that is refused', () async {
    final Uint8List first = await write(1);
    await read(first);
    int calls = 0;
    await expectLater(opener.decryptBytes(first, _alice, beforeCommit: (_) async => calls++), throwsA(isA<DuplicateMessageException>()));
    // Once alice has an answer, her messages end with their MAC.
    final Uint8List answer = await SignalEncryptionService(protocolStore: bob.store).encryptBytes(Uint8List.fromList(<int>[9]), _alice);
    await SignalDecryptionService(protocolStore: alice.store).decryptBytes(answer, _bob);
    final Uint8List broken = await write(2);
    broken.last ^= 1;
    await expectLater(opener.decryptBytes(broken, _alice, beforeCommit: (_) async => calls++), throwsA(anything));

    // Somebody else's key under alice's name.
    final _Device mallory = await _device();
    await _startSession(mallory, bob);
    final Uint8List forged = await SignalEncryptionService(protocolStore: mallory.store).encryptBytes(Uint8List.fromList(<int>[3]), _bob);
    await expectLater(
      opener.decryptBytes(forged, _alice, beforeCommit: (_) async => calls++),
      throwsA(isA<PeerIdentityRefusedException>()),
    );
    expect(calls, 0);
  });

  test('a store without transactions is refused before anything is read, and its codec goes the ordinary way', () async {
    final InMemoryProtocolStore plain = InMemoryProtocolStore(identityKeyPair: await bob.store.getIdentityKeyPair(), localAddressId: 7);
    await plain.storeSignedPreKey(bob.registration.signedPreKeyId, await bob.store.loadSignedPreKey(bob.registration.signedPreKeyId));
    final int oneTimeId = bob.registration.oneTimePreKeys.first.id;
    await plain.storePreKey(oneTimeId, await bob.store.loadPreKey(oneTimeId));
    final int kyberId = bob.batch.kyberPreKeys.first.id;
    await plain.storeKyberPreKey(kyberId, (await bob.store.loadKyberPreKey(kyberId))!, lastResort: false);
    final SignalDecryptionService service = SignalDecryptionService(protocolStore: plain);
    expect(service.canHoldBack, isFalse);
    final Uint8List first = await write(1);
    int calls = 0;
    await expectLater(() => service.decryptBytes(first, _alice, beforeCommit: (_) async => calls++), throwsUnsupportedError);
    expect(calls, 0);
    expect(await plain.containsSession(_alice), isFalse);

    final SignalCodec codec = SignalCodec(
      encryptionService: SignalEncryptionService(protocolStore: plain),
      decryptionService: service,
      compressionService: CompressionService(),
      preKeyProvider: _NoPreKeys(),
      encryptionPolicy: const EncryptionPolicy(plaintextEventTypes: <String>{}),
      eventSink: events,
      sessionService: SignalSessionService(protocolStore: plain),
    );
    final Uint8List text = Uint8List.fromList(gzip.encode(utf8.encode('{"text":"hi"}')));
    final String wire = base64Encode(await SignalEncryptionService(protocolStore: alice.store).encryptBytes(text, _bob));
    expect(
      await codec.decodeStoring(wire, senderId: 'alice', eventTypeWireValue: 'direct_message', store: (_) async => calls++),
      <String, dynamic>{'text': 'hi'},
    );
    expect(calls, 0);
  });

  group('SignalCodec.decodeStoring', () {
    late SignalCodec codec;

    setUp(
      () => codec = SignalCodec(
        encryptionService: SignalEncryptionService(protocolStore: bob.store),
        decryptionService: opener,
        compressionService: CompressionService(),
        preKeyProvider: _NoPreKeys(),
        encryptionPolicy: const EncryptionPolicy(plaintextEventTypes: <String>{}),
        eventSink: events,
        sessionService: SignalSessionService(protocolStore: bob.store),
      ),
    );

    Future<String> wire(List<int> bytes) async =>
        base64Encode(await SignalEncryptionService(protocolStore: alice.store).encryptBytes(Uint8List.fromList(bytes), _bob));
    Future<Map<String, dynamic>> decode(String wire, {Future<void> Function(Map<String, dynamic>)? store}) => store == null
        ? codec.decode(wire, senderId: 'alice', eventTypeWireValue: 'direct_message')
        : codec.decodeStoring(wire, senderId: 'alice', eventTypeWireValue: 'direct_message', store: store);
    final List<int> payload = gzip.encode(utf8.encode('{"text":"hi"}'));

    test('stores the payload; when that fails the same bytes decode again', () async {
      final String first = await wire(payload);
      await expectLater(decode(first, store: (_) => throw _Ended()), throwsA(isA<DecryptionFailure>()));
      Map<String, dynamic>? stored;
      expect(await decode(first, store: (Map<String, dynamic> p) async => stored = p), <String, dynamic>{'text': 'hi'});
      expect(stored, <String, dynamic>{'text': 'hi'});
      await expectLater(
        decode(first),
        throwsA(isA<DecryptionFailure>().having((DecryptionFailure e) => e.kind, 'kind', DecryptFailureKind.duplicate)),
      );
    });

    test('AM-5664: refuses a payload over the size limit each time, its key unused, and what follows it is stored', () async {
      String text(int length) => '{"text":"${'a' * length}"}';
      final String tooLarge = await wire(gzip.encode(utf8.encode(text(kMaxUnpackedBytes))));
      final String next = await wire(gzip.encode(utf8.encode(text(3))));
      final List<Object?> stored = <Object?>[];
      Future<void> refuses() => expectLater(
        decode(tooLarge, store: (Map<String, dynamic> p) async => stored.add(p['text'])),
        throwsA(isA<EventDecodeRejected>().having((EventDecodeRejected e) => e.reason, 'reason', DecodeRejectionReason.tooLarge)),
      );
      await refuses();
      await refuses();
      expect(events.added, isEmpty);
      await decode(next, store: (Map<String, dynamic> p) async => stored.add(p['text']));
      await refuses();
      expect(stored, <String>['aaa']);
    });

    test('stores nothing of a payload that cannot be read, which fails as without it', () async {
      int calls = 0;
      final String unreadable = await wire(<int>[1, 2, 3]);
      await expectLater(decode(unreadable, store: (_) async => calls++), throwsA(isNot(isA<DecryptionFailure>())));
      expect(calls, 0);
      await expectLater(
        decode(unreadable),
        throwsA(isA<DecryptionFailure>().having((DecryptionFailure e) => e.kind, 'kind', DecryptFailureKind.duplicate)),
      );
    });
  });
}
