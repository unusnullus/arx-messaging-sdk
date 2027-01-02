import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/src/codec/internal_session_manager.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import '../support/fake_identity_verifier.dart';

typedef _Kyber = ({Uint8List record, SignalKyberPreKey public});

final Map<String, _Kyber> _kyberByIdentity = <String, _Kyber>{};

/// The Kyber prekey of [identity]; one per identity, so a store and the bundles
/// served for it agree.
_Kyber _kyberOf(IdentityKeyPair identity) =>
    _kyberByIdentity.putIfAbsent(base64Encode(identity.getPublicKey().serialize()), () => generateKyberPreKey(identity, 1));

/// A [PreKeyProvider] backed by a local [InMemoryProtocolStore] for testing.
/// Returns pre-key data derived from the store's identity and key material.
class _FakePreKeyProvider implements PreKeyProvider {
  final IdentityKeyPair _identity;
  final ECKeyPair _signedPreKeyPair;
  final Uint8List _signedPreKeySignature;
  final ECKeyPair _oneTimePreKeyPair;
  final int _signedPreKeyId;
  final int _oneTimePreKeyId;

  int fetchCount = 0;

  _FakePreKeyProvider({
    required IdentityKeyPair identity,
    required ECKeyPair signedPreKeyPair,
    required Uint8List signedPreKeySignature,
    required ECKeyPair oneTimePreKeyPair,
    int signedPreKeyId = 22,
    int oneTimePreKeyId = 31337,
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
      kyberPreKeyId: _kyberOf(_identity).public.id,
      publicKyberPreKey: base64Encode(_kyberOf(_identity).public.publicKey),
      kyberPreKeySignature: base64Encode(_kyberOf(_identity).public.signature),
    );
  }
}

/// A [PreKeyProvider] that delays its response, allowing concurrency tests
/// to verify that only one session build happens at a time.
class _DelayedPreKeyProvider implements PreKeyProvider {
  final _FakePreKeyProvider _inner;
  final Duration _delay;

  _DelayedPreKeyProvider({required _FakePreKeyProvider inner, Duration delay = const Duration(milliseconds: 50)})
    : _inner = inner,
      _delay = delay;

  int get fetchCount => _inner.fetchCount;

  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    await Future<void>.delayed(_delay);
    return _inner.fetchPreKeys(peerId);
  }
}

/// Answers when the test does: each fetch waits in [fetches].
class _ManualPreKeyProvider implements PreKeyProvider {
  final List<Completer<RemotePreKeyData>> fetches = <Completer<RemotePreKeyData>>[];

  Future<void> asked([int times = 1]) async {
    while (fetches.length < times) {
      await Future<void>.delayed(const Duration(milliseconds: 1));
    }
  }

  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) {
    fetches.add(Completer<RemotePreKeyData>());
    return fetches.last.future;
  }
}

class _FailingPreKeyProvider implements PreKeyProvider {
  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    throw Exception('network error');
  }
}

class _AliceStore extends InMemoryProtocolStore {
  _AliceStore({required super.identityKeyPair, required super.localAddressId});

  bool failSessionWrites = false;

  @override
  Future<void> storeSession(SignalProtocolAddress address, SessionRecord record) =>
      failSessionWrites ? Future<void>.error(StateError('disk full')) : super.storeSession(address, record);

  /// Runs once, after the next time the session was read.
  Future<void> Function()? afterRead;

  @override
  Future<Uint8List?> loadSessionBytes(SignalProtocolAddress address) async {
    final Uint8List? record = await super.loadSessionBytes(address);
    final Future<void> Function()? then = afterRead;
    afterRead = null;
    await then?.call();
    return record;
  }
}

void main() {
  setUpAll(ensureSignalRustLoaded);
  const int signedPreKeyId = 22;
  const int oneTimePreKeyId = 31337;
  const String bobPeerId = 'bob';

  late _AliceStore aliceStore;
  late InMemoryProtocolStore bobStore;
  late IdentityKeyPair bobIdentity;
  late ECKeyPair bobSignedPreKeyPair;
  late Uint8List bobSignedPreKeySignature;
  late ECKeyPair bobOneTimePreKeyPair;

  late SignalSessionService sessionService;
  late SignalAddressParser addressParser;
  late PreKeyBundleBuilder bundleBuilder;
  late SignalCryptoEventStreamImpl eventStream;

  setUp(() async {
    aliceStore = _AliceStore(identityKeyPair: generateIdentityKeyPair(), localAddressId: generateRegistrationId(false));

    bobIdentity = generateIdentityKeyPair();
    bobSignedPreKeyPair = Curve.generateKeyPair();
    bobSignedPreKeySignature = Curve.calculateSignature(bobIdentity.getPrivateKey(), bobSignedPreKeyPair.publicKey.serialize());
    bobOneTimePreKeyPair = Curve.generateKeyPair();

    bobStore = InMemoryProtocolStore(identityKeyPair: bobIdentity, localAddressId: generateRegistrationId(false));
    await bobStore.storePreKey(oneTimePreKeyId, PreKeyRecord(oneTimePreKeyId, bobOneTimePreKeyPair));
    await bobStore.storeSignedPreKey(
      signedPreKeyId,
      SignedPreKeyRecord(signedPreKeyId, Int64(DateTime.now().millisecondsSinceEpoch), bobSignedPreKeyPair, bobSignedPreKeySignature),
    );

    await bobStore.storeKyberPreKey(_kyberOf(bobIdentity).public.id, _kyberOf(bobIdentity).record, lastResort: true);

    sessionService = SignalSessionService(protocolStore: aliceStore);
    addressParser = SignalAddressParser();
    bundleBuilder = PreKeyBundleBuilder();
    eventStream = SignalCryptoEventStreamImpl();
  });

  tearDown(() {
    eventStream.dispose();
  });

  _FakePreKeyProvider buildProvider() => _FakePreKeyProvider(
    identity: bobIdentity,
    signedPreKeyPair: bobSignedPreKeyPair,
    signedPreKeySignature: bobSignedPreKeySignature,
    oneTimePreKeyPair: bobOneTimePreKeyPair,
  );

  InternalSessionManager buildManager({PreKeyProvider? provider, Duration? restartWait}) {
    return InternalSessionManager(
      sessionService: sessionService,
      preKeyProvider:
          provider ??
          _FakePreKeyProvider(
            identity: bobIdentity,
            signedPreKeyPair: bobSignedPreKeyPair,
            signedPreKeySignature: bobSignedPreKeySignature,
            oneTimePreKeyPair: bobOneTimePreKeyPair,
            signedPreKeyId: signedPreKeyId,
            oneTimePreKeyId: oneTimePreKeyId,
          ),
      bundleBuilder: bundleBuilder,
      addressParser: addressParser,
      eventSink: eventStream,
      restartWait: restartWait ?? const Duration(seconds: 10),
    );
  }

  group('InternalSessionManager', () {
    test('ensureSession: no-op when session already exists', () async {
      final _FakePreKeyProvider provider = _FakePreKeyProvider(
        identity: bobIdentity,
        signedPreKeyPair: bobSignedPreKeyPair,
        signedPreKeySignature: bobSignedPreKeySignature,
        oneTimePreKeyPair: bobOneTimePreKeyPair,
        signedPreKeyId: signedPreKeyId,
        oneTimePreKeyId: oneTimePreKeyId,
      );

      final InternalSessionManager manager = buildManager(provider: provider);

      await manager.ensureSession(bobPeerId);
      expect(provider.fetchCount, equals(1));

      await manager.ensureSession(bobPeerId);
      expect(provider.fetchCount, equals(1));
    });

    test('ensureSession: builds session when none exists', () async {
      final InternalSessionManager manager = buildManager();

      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isFalse);

      await manager.ensureSession(bobPeerId);

      expect(await sessionService.hasSession(bobAddr), isTrue);
    });

    test('ensureSession: throws SessionNotEstablished on PreKeyProvider failure', () async {
      final InternalSessionManager manager = buildManager(provider: _FailingPreKeyProvider());

      await expectLater(
        manager.ensureSession(bobPeerId),
        throwsA(isA<SessionNotEstablished>().having((SessionNotEstablished e) => e.peerId, 'peerId', equals(bobPeerId))),
      );
    });

    test('ensureSession: second call for same peer is no-op', () async {
      final _FakePreKeyProvider provider = _FakePreKeyProvider(
        identity: bobIdentity,
        signedPreKeyPair: bobSignedPreKeyPair,
        signedPreKeySignature: bobSignedPreKeySignature,
        oneTimePreKeyPair: bobOneTimePreKeyPair,
        signedPreKeyId: signedPreKeyId,
        oneTimePreKeyId: oneTimePreKeyId,
      );

      final InternalSessionManager manager = buildManager(provider: provider);

      await manager.ensureSession(bobPeerId);
      await manager.ensureSession(bobPeerId);

      expect(provider.fetchCount, equals(1));
    });

    test('resetPeerSession: deletes existing session and emits event', () async {
      final InternalSessionManager manager = buildManager();

      await manager.ensureSession(bobPeerId);
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isTrue);

      final List<CryptoEvent> emitted = <CryptoEvent>[];
      eventStream.events.listen(emitted.add);

      await manager.resetPeerSession(bobPeerId);

      expect(await sessionService.hasSession(bobAddr), isFalse);

      await Future<void>.delayed(Duration.zero);
      expect(emitted, hasLength(1));
      expect(emitted.first, isA<PeerSecureChannelReset>());
      expect((emitted.first as PeerSecureChannelReset).peerId, equals(bobPeerId));
    });

    test('resetPeerSession: preserves stored remote identity (no TOFU downgrade)', () async {
      final InternalSessionManager manager = buildManager();

      await manager.ensureSession(bobPeerId);
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await aliceStore.getIdentity(bobAddr), isNotNull, reason: 'identity stored after build');

      await manager.resetPeerSession(bobPeerId);

      expect(await sessionService.hasSession(bobAddr), isFalse);
      expect((await aliceStore.getIdentity(bobAddr))!.serialize(), bobIdentity.getPublicKey().serialize());

      // A restore signal does not authorize a replacement key.
      final IdentityKey arbitraryNewKey = generateIdentityKeyPair().getPublicKey();
      expect(await aliceStore.isTrustedIdentity(bobAddr, arbitraryNewKey, Direction.receiving), isFalse);
    });

    test('resetSessionKeepIdentity: deletes session but KEEPS the pinned identity (no TOFU downgrade)', () async {
      // PRD-235 IT-1 — the heal path resets via this method. An unauthenticated
      // decrypt failure must delete the desynced session WITHOUT unpinning the
      // identity: a spoofed/changed identity must still be rejected afterwards.
      // Server-signaled resets now preserve the same pin invariant.
      final InternalSessionManager manager = buildManager();

      await manager.ensureSession(bobPeerId);
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isTrue);
      expect(await aliceStore.getIdentity(bobAddr), isNotNull, reason: 'identity stored after build');

      final List<CryptoEvent> emitted = <CryptoEvent>[];
      eventStream.events.listen(emitted.add);

      await manager.resetSessionKeepIdentity(bobPeerId);

      expect(await sessionService.hasSession(bobAddr), isFalse, reason: 'session deleted');
      expect(await aliceStore.getIdentity(bobAddr), isNotNull, reason: 'identity KEPT (not unpinned) on an unauthenticated reset');

      // TOFU is NOT restored: an arbitrary different identity is still rejected,
      // because the original identity remains pinned (Global Plan §31/§33/§35).
      final IdentityKey arbitraryNewKey = generateIdentityKeyPair().getPublicKey();
      expect(
        await aliceStore.isTrustedIdentity(bobAddr, arbitraryNewKey, Direction.receiving),
        isFalse,
        reason: 'a changed identity is still rejected — decrypt failure never downgrades to TOFU',
      );

      await Future<void>.delayed(Duration.zero);
      expect(emitted, hasLength(1));
      expect(emitted.first, isA<PeerSecureChannelReset>());
      expect((emitted.first as PeerSecureChannelReset).peerId, equals(bobPeerId));
    });

    test('resetPeerSession: emits event even when no session existed', () async {
      final InternalSessionManager manager = buildManager();

      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isFalse);

      final List<CryptoEvent> emitted = <CryptoEvent>[];
      eventStream.events.listen(emitted.add);

      await manager.resetPeerSession(bobPeerId);

      await Future<void>.delayed(Duration.zero);
      expect(emitted, hasLength(1));
      expect(emitted.first, isA<PeerSecureChannelReset>());
      expect((emitted.first as PeerSecureChannelReset).peerId, equals(bobPeerId));
    });

    test('rebuildSession: fetch failure leaves the existing session intact and emits no reset', () async {
      // Build a live session first with a working provider.
      final InternalSessionManager working = buildManager();
      await working.ensureSession(bobPeerId);
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isTrue);

      final List<CryptoEvent> emitted = <CryptoEvent>[];
      eventStream.events.listen(emitted.add);

      // A rebuild whose pre-key fetch fails must NOT tear the session down —
      // this is the PRD-203 stranding fix: a heal that cannot fetch a bundle
      // leaves the live session in place instead of deleting it.
      final InternalSessionManager failing = buildManager(provider: _FailingPreKeyProvider());
      await expectLater(
        failing.rebuildSession(bobPeerId),
        throwsA(isA<SessionNotEstablished>().having((SessionNotEstablished e) => e.peerId, 'peerId', equals(bobPeerId))),
      );

      expect(await sessionService.hasSession(bobAddr), isTrue, reason: 'session preserved on fetch failure');
      await Future<void>.delayed(Duration.zero);
      expect(emitted, isEmpty, reason: 'no PeerSecureChannelReset when nothing was reset');
    });

    test('rebuildSession: on fetch success replaces the session and preserves delayed ciphertext', () async {
      final InternalSessionManager manager = buildManager();
      await manager.ensureSession(bobPeerId);
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isTrue);

      final Uint8List originalRecord = (await aliceStore.loadSession(bobAddr)).serialize();
      final SignalProtocolAddress aliceAddr = addressParser.parse('alice');
      final Uint8List first = await SignalEncryptionService(protocolStore: aliceStore).encryptBytes(Uint8List.fromList(<int>[1]), bobAddr);
      await SignalDecryptionService(protocolStore: bobStore).decryptBytes(first, aliceAddr);
      final Uint8List delayed = await SignalEncryptionService(
        protocolStore: bobStore,
      ).encryptBytes(Uint8List.fromList(<int>[2]), aliceAddr);

      final List<CryptoEvent> emitted = <CryptoEvent>[];
      eventStream.events.listen(emitted.add);

      // Production stores round-trip serialized records on load; the in-memory
      // helper retains SessionRecord.isFresh otherwise and skips archiving.
      await aliceStore.storeSession(bobAddr, SessionRecord.fromSerialized((await aliceStore.loadSession(bobAddr)).serialize()));
      await manager.rebuildSession(bobPeerId);

      expect(await sessionService.hasSession(bobAddr), isTrue, reason: 'a fresh session exists after rebuild');
      expect(
        (await aliceStore.loadSession(bobAddr)).serialize(),
        isNot(equals(originalRecord)),
        reason: 'a new session replaced the old one',
      );
      final DecryptionResult result = await SignalDecryptionService(protocolStore: aliceStore).decryptBytes(delayed, bobAddr);
      expect(result.bytes, <int>[2], reason: 'libsignal retains the previous session for delayed authenticated ciphertext');
      await Future<void>.delayed(Duration.zero);
      expect(emitted.whereType<PeerSecureChannelReset>(), hasLength(1), reason: 'reset emitted exactly once on the success path');
    });

    // AM-1720 Phase 1a — the heal path is UNAUTHENTICATED (a decrypt failure is
    // attacker-triggerable). `resetSessionKeepIdentity` kept the pin, but the
    // rebuild that followed used to auto-rotate it one call later inside
    // `SignalSessionService.buildSession`, so the guarantee documented on
    // `resetSessionKeepIdentity` was false. These two tests pin the real
    // contract: heal never rotates; legacy establishment still can.
    test('resetPeerSession then rebuildSession still refuses a changed identity', () async {
      final InternalSessionManager manager = buildManager();
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);

      // Pin an identity for Bob that differs from the one the fetched bundle
      // carries — "the peer re-registered", or an attacker swapped the bundle.
      final IdentityKey pinned = generateIdentityKeyPair().getPublicKey();
      await aliceStore.saveIdentity(bobAddr, pinned);

      final List<CryptoEvent> emitted = <CryptoEvent>[];
      eventStream.events.listen(emitted.add);

      await manager.resetPeerSession(bobPeerId);
      expect((await aliceStore.getIdentity(bobAddr))!.serialize(), pinned.serialize());
      await expectLater(
        manager.rebuildSession(bobPeerId),
        throwsA(
          isA<SessionNotEstablished>()
              .having((SessionNotEstablished e) => e.peerId, 'peerId', equals(bobPeerId))
              // Review follow-up: the reason must name the POLICY, so this case
              // is distinguishable in a log from an authenticated caller whose
              // rotate-and-retry also failed. Reporting both as "rotation not
              // permitted" would send a reader hunting for a gate that was
              // never closed on that path.
              .having((SessionNotEstablished e) => e.reason, 'reason', contains('rotation not permitted')),
        ),
      );

      final IdentityKey? stored = await aliceStore.getIdentity(bobAddr);
      expect(stored, isNotNull);
      expect(stored!.serialize(), equals(pinned.serialize()), reason: 'an unauthenticated heal must NOT adopt the new identity');
      expect(await sessionService.hasSession(bobAddr), isFalse, reason: 'no session built from an untrusted bundle');
      expect(
        await aliceStore.isTrustedIdentity(bobAddr, bobIdentity.getPublicKey(), Direction.receiving),
        isFalse,
        reason: 'the pin still rejects the changed identity after the failed heal',
      );
    });

    test('resetPeerSession + ensureSession refuses a changed identity without a verifier', () async {
      final InternalSessionManager manager = buildManager();
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);

      final IdentityKey stale = generateIdentityKeyPair().getPublicKey();
      await aliceStore.saveIdentity(bobAddr, stale);

      await manager.resetPeerSession(bobPeerId);
      await expectLater(manager.ensureSession(bobPeerId), throwsA(isA<PeerIdentityRefusedException>()));

      expect(await sessionService.hasSession(bobAddr), isFalse);
      expect((await aliceStore.getIdentity(bobAddr))!.serialize(), stale.serialize());
    });

    for (final bool changedIdentity in <bool>[true, false]) {
      test('rebuildSession preserves a live session on ${changedIdentity ? 'changed identity' : 'invalid signature'}', () async {
        final InternalSessionManager working = buildManager();
        await working.ensureSession(bobPeerId);
        final SignalProtocolAddress address = addressParser.parse(bobPeerId);
        final Uint8List before = (await aliceStore.loadSession(address)).serialize();
        final IdentityKeyPair candidate = changedIdentity ? generateIdentityKeyPair() : bobIdentity;
        final InternalSessionManager refusing = buildManager(
          provider: _FakePreKeyProvider(
            identity: candidate,
            signedPreKeyPair: bobSignedPreKeyPair,
            signedPreKeySignature: changedIdentity
                ? Curve.calculateSignature(candidate.getPrivateKey(), bobSignedPreKeyPair.publicKey.serialize())
                : Uint8List(64),
            oneTimePreKeyPair: bobOneTimePreKeyPair,
          ),
        );
        final List<CryptoEvent> emitted = <CryptoEvent>[];
        final StreamSubscription<CryptoEvent> subscription = eventStream.events.listen(emitted.add);
        try {
          await expectLater(refusing.rebuildSession(bobPeerId), throwsA(isA<SessionNotEstablished>()));
          expect(await aliceStore.containsSession(address), isTrue);
          expect((await aliceStore.loadSession(address)).serialize(), before);
          expect((await aliceStore.getIdentity(address))!.serialize(), bobIdentity.getPublicKey().serialize());
          await Future<void>(() {});
          expect(emitted, isEmpty, reason: 'failed repair must not announce a successful reset');
        } finally {
          await subscription.cancel();
        }
      });
    }

    test('rebuildSession: no prior session — fetch failure still throws and creates nothing', () async {
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isFalse);

      final List<CryptoEvent> emitted = <CryptoEvent>[];
      eventStream.events.listen(emitted.add);

      final InternalSessionManager failing = buildManager(provider: _FailingPreKeyProvider());
      await expectLater(failing.rebuildSession(bobPeerId), throwsA(isA<SessionNotEstablished>()));

      expect(await sessionService.hasSession(bobAddr), isFalse);
      await Future<void>.delayed(Duration.zero);
      expect(emitted, isEmpty);
    });

    test('ensureSession after resetPeerSession: builds a new session', () async {
      final _FakePreKeyProvider provider = _FakePreKeyProvider(
        identity: bobIdentity,
        signedPreKeyPair: bobSignedPreKeyPair,
        signedPreKeySignature: bobSignedPreKeySignature,
        oneTimePreKeyPair: bobOneTimePreKeyPair,
        signedPreKeyId: signedPreKeyId,
        oneTimePreKeyId: oneTimePreKeyId,
      );

      final InternalSessionManager manager = buildManager(provider: provider);

      await manager.ensureSession(bobPeerId);
      expect(provider.fetchCount, equals(1));

      await manager.resetPeerSession(bobPeerId);

      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isFalse);

      // Need fresh one-time pre-key material since the first was consumed
      final ECKeyPair freshOneTimePreKeyPair = Curve.generateKeyPair();
      const int freshOneTimePreKeyId = 99999;
      await bobStore.storePreKey(freshOneTimePreKeyId, PreKeyRecord(freshOneTimePreKeyId, freshOneTimePreKeyPair));

      final _FakePreKeyProvider freshProvider = _FakePreKeyProvider(
        identity: bobIdentity,
        signedPreKeyPair: bobSignedPreKeyPair,
        signedPreKeySignature: bobSignedPreKeySignature,
        oneTimePreKeyPair: freshOneTimePreKeyPair,
        signedPreKeyId: signedPreKeyId,
        oneTimePreKeyId: freshOneTimePreKeyId,
      );

      final InternalSessionManager freshManager = InternalSessionManager(
        sessionService: sessionService,
        preKeyProvider: freshProvider,
        bundleBuilder: bundleBuilder,
        addressParser: addressParser,
        eventSink: eventStream,
      );

      await freshManager.ensureSession(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isTrue);
      expect(freshProvider.fetchCount, equals(1));
    });

    test('concurrent ensureSession calls coalesce into one build', () async {
      final _FakePreKeyProvider inner = _FakePreKeyProvider(
        identity: bobIdentity,
        signedPreKeyPair: bobSignedPreKeyPair,
        signedPreKeySignature: bobSignedPreKeySignature,
        oneTimePreKeyPair: bobOneTimePreKeyPair,
        signedPreKeyId: signedPreKeyId,
        oneTimePreKeyId: oneTimePreKeyId,
      );
      final _DelayedPreKeyProvider provider = _DelayedPreKeyProvider(inner: inner);
      final InternalSessionManager manager = buildManager(provider: provider);

      final Future<void> first = manager.ensureSession(bobPeerId);
      final Future<void> second = manager.ensureSession(bobPeerId);

      await Future.wait(<Future<void>>[first, second]);

      expect(provider.fetchCount, equals(1), reason: 'only one fetch for concurrent calls');
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isTrue);
    });

    test('concurrent ensureSession: both callers see error if build fails', () async {
      final _FailingPreKeyProvider failProvider = _FailingPreKeyProvider();
      final InternalSessionManager manager = buildManager(provider: failProvider);

      final Future<void> first = manager.ensureSession(bobPeerId);
      final Future<void> second = manager.ensureSession(bobPeerId);

      await expectLater(first, throwsA(isA<SessionNotEstablished>()));
      await expectLater(second, throwsA(isA<SessionNotEstablished>()));
    });
  });

  // PRD-153D — proactive session establishment from an already-fetched bundle
  // (sibling devices' signal_identities) and quiet teardown on device removal.
  group('InternalSessionManager (PRD-153D bundle path)', () {
    RemotePreKeyData bobBundle({ECKeyPair? oneTimePreKeyPair, int? oneTimePreKeyId}) {
      return RemotePreKeyData(
        publicIdentityKey: base64Encode(bobIdentity.getPublicKey().serialize()),
        publicSignedPreKey: base64Encode(bobSignedPreKeyPair.publicKey.serialize()),
        signedPreKeySignature: base64Encode(bobSignedPreKeySignature),
        signedPreKeyId: signedPreKeyId,
        publicOneTimePreKey: oneTimePreKeyPair == null ? null : base64Encode(oneTimePreKeyPair.publicKey.serialize()),
        oneTimePreKeyId: oneTimePreKeyId,
        kyberPreKeyId: _kyberOf(bobIdentity).public.id,
        publicKyberPreKey: base64Encode(_kyberOf(bobIdentity).public.publicKey),
        kyberPreKeySignature: base64Encode(_kyberOf(bobIdentity).public.signature),
      );
    }

    test('ensureSessionWithBundle: builds a session from the provided bundle (no fetch)', () async {
      // A provider that fails if touched — proves the bundle path never fetches.
      final InternalSessionManager manager = buildManager(provider: _FailingPreKeyProvider());
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isFalse);

      await manager.ensureSessionWithBundle(
        bobPeerId,
        bobBundle(oneTimePreKeyPair: bobOneTimePreKeyPair, oneTimePreKeyId: oneTimePreKeyId),
      );

      expect(await sessionService.hasSession(bobAddr), isTrue);
    });

    test('ensureSessionWithBundle: idempotent no-op when a session already exists', () async {
      final InternalSessionManager manager = buildManager(provider: _FailingPreKeyProvider());
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);

      await manager.ensureSessionWithBundle(
        bobPeerId,
        bobBundle(oneTimePreKeyPair: bobOneTimePreKeyPair, oneTimePreKeyId: oneTimePreKeyId),
      );
      expect(await sessionService.hasSession(bobAddr), isTrue);

      // Second call (even with a different bundle) must not throw or rebuild.
      final ECKeyPair otherOtp = Curve.generateKeyPair();
      await manager.ensureSessionWithBundle(bobPeerId, bobBundle(oneTimePreKeyPair: otherOtp, oneTimePreKeyId: 4242));

      expect(await sessionService.hasSession(bobAddr), isTrue);
    });

    test('ensureSessionWithBundle: establishes a session even when the bundle has no one-time pre-key (OPKs exhausted)', () async {
      final InternalSessionManager manager = buildManager(provider: _FailingPreKeyProvider());
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);

      await manager.ensureSessionWithBundle(bobPeerId, bobBundle());

      expect(await sessionService.hasSession(bobAddr), isTrue);
    });

    test('deleteSession: removes the session and preserves the stored identity', () async {
      final InternalSessionManager manager = buildManager(provider: _FailingPreKeyProvider());
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);

      await manager.ensureSessionWithBundle(
        bobPeerId,
        bobBundle(oneTimePreKeyPair: bobOneTimePreKeyPair, oneTimePreKeyId: oneTimePreKeyId),
      );
      expect(await sessionService.hasSession(bobAddr), isTrue);
      expect(await aliceStore.getIdentity(bobAddr), isNotNull);

      await manager.deleteSession(bobPeerId);

      expect(await sessionService.hasSession(bobAddr), isFalse);
      expect((await aliceStore.getIdentity(bobAddr))!.serialize(), bobIdentity.getPublicKey().serialize());
    });

    test('deleteSession: no-op (no throw) when there is no session', () async {
      final InternalSessionManager manager = buildManager(provider: _FailingPreKeyProvider());
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);
      expect(await sessionService.hasSession(bobAddr), isFalse);

      await manager.deleteSession(bobPeerId);

      expect(await sessionService.hasSession(bobAddr), isFalse);
    });

    test('ensureSessionWithBundle: refuses a changed identity without a verifier', () async {
      final InternalSessionManager manager = buildManager(provider: _FailingPreKeyProvider());
      final SignalProtocolAddress bobAddr = addressParser.parse(bobPeerId);

      final IdentityKey stale = generateIdentityKeyPair().getPublicKey();
      await aliceStore.saveIdentity(bobAddr, stale);

      await expectLater(
        manager.ensureSessionWithBundle(bobPeerId, bobBundle(oneTimePreKeyPair: bobOneTimePreKeyPair, oneTimePreKeyId: oneTimePreKeyId)),
        throwsA(isA<PeerIdentityRefusedException>()),
      );

      expect(await sessionService.hasSession(bobAddr), isFalse);
      expect((await aliceStore.getIdentity(bobAddr))!.serialize(), stale.serialize());
    });

    test('two sibling addresses (same account, different installation_token) get independent sessions', () async {
      // Option Y addressing: name = "{registrationId}::{installation_token}".
      // Confirms the name-keyed session store keeps sibling sessions distinct
      // (no collision), which is the crux of PRD-153D.
      final InternalSessionManager manager = buildManager(provider: _FailingPreKeyProvider());
      const String siblingA = '0xacc::tokenA';
      const String siblingB = '0xacc::tokenB';

      await manager.ensureSessionWithBundle(siblingA, bobBundle(oneTimePreKeyPair: bobOneTimePreKeyPair, oneTimePreKeyId: oneTimePreKeyId));
      final ECKeyPair otpB = Curve.generateKeyPair();
      await manager.ensureSessionWithBundle(siblingB, bobBundle(oneTimePreKeyPair: otpB, oneTimePreKeyId: 555));

      expect(await sessionService.hasSession(addressParser.parse(siblingA)), isTrue);
      expect(await sessionService.hasSession(addressParser.parse(siblingB)), isTrue);

      // Removing one sibling leaves the other intact.
      await manager.deleteSession(siblingA);
      expect(await sessionService.hasSession(addressParser.parse(siblingA)), isFalse);
      expect(await sessionService.hasSession(addressParser.parse(siblingB)), isTrue);
    });

    group('restartUnansweredSession', () {
      final SignalProtocolAddress bobAddr = SignalAddressParser().parse(bobPeerId);
      final SignalProtocolAddress aliceAddr = SignalAddressParser().parse('alice');

      Future<Uint8List> toBob(int n) =>
          SignalEncryptionService(protocolStore: aliceStore).encryptBytes(Uint8List.fromList(<int>[n]), bobAddr);
      Future<Uint8List?> record() => aliceStore.loadSessionBytes(bobAddr);
      Future<void> bobAnswers() async {
        await SignalDecryptionService(protocolStore: bobStore).decryptBytes(await toBob(1), aliceAddr);
        final Uint8List answer = await SignalEncryptionService(
          protocolStore: bobStore,
        ).encryptBytes(Uint8List.fromList(<int>[2]), aliceAddr);
        await SignalDecryptionService(protocolStore: aliceStore).decryptBytes(answer, bobAddr);
      }

      test('an unanswered session is started again once for calls at the same time; the peer reads the new one', () async {
        final _FakePreKeyProvider provider = buildProvider();
        final InternalSessionManager manager = buildManager(provider: _DelayedPreKeyProvider(inner: provider));
        await manager.ensureSession(bobPeerId);
        final Uint8List? before = await record();

        expect(
          await Future.wait(<Future<bool>>[manager.restartUnansweredSession(bobPeerId), manager.restartUnansweredSession(bobPeerId)]),
          <bool>[true, true],
        );

        expect(provider.fetchCount, 2);
        expect(await record(), isNot(before));
        final DecryptionResult read = await SignalDecryptionService(protocolStore: bobStore).decryptBytes(await toBob(1), aliceAddr);
        expect(read.bytes, <int>[1]);
      });

      test('an answered session and no session are left alone', () async {
        final _FakePreKeyProvider provider = buildProvider();
        final InternalSessionManager manager = buildManager(provider: provider);
        expect(await manager.restartUnansweredSession(bobPeerId), isFalse);
        expect(await record(), isNull);

        await manager.ensureSession(bobPeerId);
        await bobAnswers();
        final Uint8List? before = await record();
        expect(await manager.restartUnansweredSession(bobPeerId), isFalse);
        expect(await record(), before);
        expect(provider.fetchCount, 1);
      });

      test('ensureSession waits for a restart, also for one that fails', () async {
        final _FakePreKeyProvider provider = buildProvider();
        final InternalSessionManager manager = buildManager(provider: _DelayedPreKeyProvider(inner: provider));
        await manager.ensureSession(bobPeerId);
        final Uint8List? before = await record();
        unawaited(manager.restartUnansweredSession(bobPeerId));
        await manager.ensureSession(bobPeerId);
        final Uint8List? restarted = await record();
        expect(restarted, isNot(before));

        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final InternalSessionManager failing = buildManager(provider: keys);
        final Future<void> failed = expectLater(failing.restartUnansweredSession(bobPeerId), throwsA(isA<SessionNotEstablished>()));
        bool ready = false;
        final Future<void> send = failing.ensureSession(bobPeerId).then((_) => ready = true);
        await keys.asked();
        await Future<void>.delayed(const Duration(milliseconds: 50));
        expect(ready, isFalse);
        keys.fetches.single.completeError(Exception('network error'));
        await send;
        await failed;
        expect(await record(), restarted);
      });

      test('ensureSession that began just before a restart waits for it too', () async {
        final _FakePreKeyProvider provider = buildProvider();
        final InternalSessionManager manager = buildManager(provider: _DelayedPreKeyProvider(inner: provider));
        await manager.ensureSession(bobPeerId);
        final Uint8List? before = await record();
        final Future<void> send = manager.ensureSession(bobPeerId);
        final Future<void> restart = manager.restartUnansweredSession(bobPeerId);
        await send;
        expect(await record(), isNot(before));
        await restart;
      });

      final Map<String, Future<void> Function()> changes = <String, Future<void> Function()>{
        'is answered': bobAnswers,
        'is removed': () => sessionService.deleteSession(bobAddr),
        'is replaced': () async {
          await sessionService.deleteSession(bobAddr);
          await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        },
      };
      for (final MapEntry<String, Future<void> Function()> change in changes.entries) {
        test('a session that ${change.key} while the keys are fetched is left alone', () async {
          await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
          final List<CryptoEvent> events = <CryptoEvent>[];
          final StreamSubscription<CryptoEvent> listening = eventStream.events.listen(events.add);
          addTearDown(listening.cancel);
          final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
          final Future<void> restart = buildManager(provider: keys).restartUnansweredSession(bobPeerId);
          await keys.asked();
          await change.value();
          final Uint8List? now = await record();
          keys.fetches.single.complete(await buildProvider().fetchPreKeys(bobPeerId));
          await restart;
          await pumpEventQueue();
          expect(await record(), now);
          expect(events, isEmpty);
        });
      }

      test('a text written while the keys are fetched does not stop the restart', () async {
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final Future<void> restart = buildManager(provider: keys).restartUnansweredSession(bobPeerId);
        await keys.asked();
        await toBob(1);
        final Uint8List? before = await record();
        keys.fetches.single.complete(await buildProvider().fetchPreKeys(bobPeerId));
        await restart;
        expect(await record(), isNot(before));
      });

      test('a text and the caller wait only so long for a restart; it still ends when its keys come', () async {
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        final Uint8List? before = await record();
        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final InternalSessionManager manager = buildManager(provider: keys, restartWait: const Duration(milliseconds: 300));
        final Future<void> restart = expectLater(
          manager.restartUnansweredSession(bobPeerId).timeout(const Duration(seconds: 5)),
          throwsA(isA<SessionNotEstablished>()),
        );
        bool ready = false;
        final Future<void> send = manager.ensureSession(bobPeerId).then((_) => ready = true);
        await keys.asked();
        await Future<void>.delayed(const Duration(milliseconds: 100));
        expect(ready, isFalse);
        await send.timeout(const Duration(seconds: 5));
        await restart;
        expect(await record(), before);
        // The next text doesn't wait once more.
        await manager.ensureSession(bobPeerId).timeout(const Duration(milliseconds: 200));

        keys.fetches.single.complete(await buildProvider().fetchPreKeys(bobPeerId));
        await Future<void>.delayed(const Duration(milliseconds: 200));
        expect(await record(), isNot(before));
      });

      test('keys that never come do not stop a later restart, and change nothing when they come after it', () async {
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        final Uint8List? before = await record();
        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final InternalSessionManager manager = buildManager(provider: keys, restartWait: const Duration(milliseconds: 100));
        manager.restartUnansweredSession(bobPeerId).ignore();
        await manager.ensureSession(bobPeerId);

        final Future<void> second = manager.restartUnansweredSession(bobPeerId);
        await keys.asked(2).timeout(const Duration(seconds: 5));
        keys.fetches.last.complete(await buildProvider().fetchPreKeys(bobPeerId));
        await second;
        final Uint8List? restarted = await record();
        expect(restarted, isNot(before));
        keys.fetches.first.complete(await buildProvider().fetchPreKeys(bobPeerId));
        await Future<void>.delayed(const Duration(milliseconds: 200));
        expect(await record(), restarted);
      });

      test('a restart asked for a newer session while one for the older session runs is done after it', () async {
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final InternalSessionManager manager = buildManager(provider: keys);
        final Future<bool> older = manager.restartUnansweredSession(bobPeerId);
        await keys.asked();
        await buildManager(provider: buildProvider()).rebuildSession(bobPeerId);
        final Uint8List? newer = await record();
        final Future<List<bool>> asked = Future.wait(<Future<bool>>[
          manager.restartUnansweredSession(bobPeerId),
          manager.restartUnansweredSession(bobPeerId),
        ]);
        await pumpEventQueue();
        keys.fetches.first.complete(await buildProvider().fetchPreKeys(bobPeerId));
        expect(await older, isFalse);
        expect(await record(), newer);
        await keys.asked(2).timeout(const Duration(seconds: 5));
        keys.fetches.last.complete(await buildProvider().fetchPreKeys(bobPeerId));
        expect(await asked, <bool>[true, true]);
        expect(await record(), isNot(newer));
        expect(keys.fetches, hasLength(2));
      });

      for (final String end in <String>['fails', 'takes too long']) {
        test('a restart asked for a newer session begins also when the older one $end', () async {
          await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
          final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
          final InternalSessionManager manager = buildManager(provider: keys, restartWait: const Duration(seconds: 2));
          final Future<void> older = expectLater(manager.restartUnansweredSession(bobPeerId), throwsA(isA<SessionNotEstablished>()));
          await keys.asked();
          await buildManager(provider: buildProvider()).rebuildSession(bobPeerId);
          final Uint8List? newer = await record();
          // Asked later, so that some of its own time is left.
          await Future<void>.delayed(const Duration(seconds: 1));
          final Future<bool> asked = manager.restartUnansweredSession(bobPeerId);
          if (end == 'fails') keys.fetches.first.completeError(Exception('network error'));
          await older;
          await keys.asked(2).timeout(const Duration(seconds: 5));
          keys.fetches.last.complete(await buildProvider().fetchPreKeys(bobPeerId));
          expect(await asked, isTrue);
          expect(await record(), isNot(newer));
        });
      }

      test('with nothing to start again the answer is false, whatever becomes of a running restart', () async {
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final InternalSessionManager manager = buildManager(provider: keys);
        final Future<void> running = expectLater(manager.restartUnansweredSession(bobPeerId), throwsA(isA<SessionNotEstablished>()));
        await keys.asked();
        await bobAnswers();
        final Future<bool> asked = manager.restartUnansweredSession(bobPeerId);
        await pumpEventQueue();
        keys.fetches.single.completeError(Exception('network error'));
        await running;
        expect(await asked, isFalse);
      });

      test('a joining call takes no longer than a restart, also when its own look at the session hangs', () async {
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final InternalSessionManager manager = buildManager(provider: keys, restartWait: const Duration(milliseconds: 500));
        final Future<bool> running = manager.restartUnansweredSession(bobPeerId);
        await keys.asked();
        aliceStore.afterRead = () => Completer<void>().future;
        final Future<bool> joining = manager.restartUnansweredSession(bobPeerId);
        keys.fetches.single.complete(await buildProvider().fetchPreKeys(bobPeerId));
        expect(await running, isTrue);
        await expectLater(joining.timeout(const Duration(seconds: 5)), throwsA(isA<SessionNotEstablished>()));
      });

      test('a restart that waited for another one replaces only the session it was asked for', () async {
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final InternalSessionManager manager = buildManager(provider: keys);
        final Future<bool> older = manager.restartUnansweredSession(bobPeerId);
        await keys.asked();
        await buildManager(provider: buildProvider()).rebuildSession(bobPeerId);
        final Future<bool> asked = manager.restartUnansweredSession(bobPeerId);
        await pumpEventQueue();
        Uint8List? newest;
        keys.fetches.first.complete(await buildProvider().fetchPreKeys(bobPeerId));
        await older;
        // The waiting one looks at its session, and then a still newer one comes.
        aliceStore.afterRead = () async {
          await buildManager(provider: buildProvider()).rebuildSession(bobPeerId);
          newest = await record();
        };
        await keys.asked(2).timeout(const Duration(seconds: 5));
        keys.fetches.last.complete(await buildProvider().fetchPreKeys(bobPeerId));
        expect(await asked, isFalse);
        expect(newest, isNotNull);
        expect(await record(), newest);
      });

      test('keys without a Kyber prekey that come after the session was reset do not stop the next text', () async {
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final InternalSessionManager manager = buildManager(provider: keys);
        final Future<void> restart = manager.restartUnansweredSession(bobPeerId);
        await keys.asked();
        await manager.resetPeerSession(bobPeerId);
        final RemotePreKeyData full = await buildProvider().fetchPreKeys(bobPeerId);
        keys.fetches.single.complete(
          RemotePreKeyData(
            publicIdentityKey: full.publicIdentityKey,
            publicSignedPreKey: full.publicSignedPreKey,
            signedPreKeySignature: full.signedPreKeySignature,
            signedPreKeyId: full.signedPreKeyId,
            publicOneTimePreKey: full.publicOneTimePreKey,
            oneTimePreKeyId: full.oneTimePreKeyId,
          ),
        );
        await restart;
        final Future<void> text = manager.ensureSession(bobPeerId);
        await keys.asked(2);
        keys.fetches.last.complete(full);
        await text;
        expect(await record(), isNotNull);
      });

      test('an ordinary build keeps a usable session installed while it fetched', () async {
        sessionService = SignalSessionService(protocolStore: aliceStore, identityVerifier: FakeIdentityVerifier());
        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final InternalSessionManager manager = buildManager(provider: keys);
        final Future<void> ordinary = manager.ensureSession(bobPeerId);
        await keys.asked();
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);

        final Future<bool> restart = manager.restartUnansweredSession(bobPeerId);
        await keys.asked(2);
        final RemotePreKeyData bundle = await buildProvider().fetchPreKeys(bobPeerId);
        keys.fetches.last.complete(bundle);
        expect(await restart, isTrue);
        final Uint8List? current = await record();

        keys.fetches.first.complete(bundle);
        await ordinary;
        expect(await record(), current);
      });

      test('both restart waits share the send deadline', () async {
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        final _ManualPreKeyProvider keys = _ManualPreKeyProvider();
        final InternalSessionManager manager = buildManager(provider: keys);
        final Matcher restartError = throwsA(isA<SessionNotEstablished>());
        final Future<void> first = expectLater(manager.restartUnansweredSession(bobPeerId), restartError);
        await keys.asked();
        final Zone testZone = Zone.current;
        final List<void Function()> deadlines = <void Function()>[];
        bool ready = false;
        final Future<void> send = runZoned(
          () => manager.ensureSession(bobPeerId).then<void>((_) => ready = true),
          zoneSpecification: ZoneSpecification(
            createTimer: (Zone self, ZoneDelegate parent, Zone zone, Duration duration, void Function() callback) {
              if (duration != const Duration(seconds: 10)) return parent.createTimer(zone, duration, callback);
              final Timer timer = parent.createTimer(zone, duration, callback);
              addTearDown(timer.cancel);
              deadlines.add(() {
                timer.cancel();
                zone.run(callback);
              });
              return timer;
            },
          ),
        );
        await pumpEventQueue();
        expect(ready, isFalse);

        final Completer<void> second = Completer<void>();
        aliceStore.afterRead = () async {
          unawaited(testZone.run(() => expectLater(manager.restartUnansweredSession(bobPeerId), restartError)).then(second.complete));
          await keys.asked(2);
        };
        keys.fetches.first.completeError(StateError('first request ended'));
        await first;
        await keys.asked(2);
        await pumpEventQueue();
        expect(ready, isFalse);

        try {
          for (final void Function() deadline in deadlines) {
            deadline();
          }
          await send.timeout(const Duration(seconds: 3));
          expect(deadlines, hasLength(1));
        } finally {
          keys.fetches.last.completeError(StateError('second request ended'));
          await second.future;
          await send;
        }
      });

      test('a text waits for one more restart at most', () async {
        final InternalSessionManager manager = buildManager(provider: _DelayedPreKeyProvider(inner: buildProvider()));
        await manager.ensureSession(bobPeerId);
        bool ready = false;
        int restarts = 0;
        Future<void> next() {
          restarts++;
          return manager.restartUnansweredSession(bobPeerId);
        }

        Future<void> restart = next();
        final Future<void> send = manager.ensureSession(bobPeerId).then((_) => ready = true);
        while (!ready && restarts < 10) {
          await restart;
          restart = next();
        }
        await restart;
        await send;
        // It waited for the first two of them.
        expect(restarts, inInclusiveRange(3, 4));
      });

      test('without a restart a text looks at the session first, before a setup that came later', () async {
        final _FakePreKeyProvider provider = buildProvider();
        final InternalSessionManager manager = buildManager(provider: provider);
        final RemotePreKeyData bundle = await buildProvider().fetchPreKeys(bobPeerId);
        await Future.wait(<Future<void>>[manager.ensureSession(bobPeerId), manager.ensureSessionWithBundle(bobPeerId, bundle)]);
        expect(provider.fetchCount, 1);
      });

      test('rebuildSession answers with a plain Future<void>', () async {
        await buildManager(provider: _FailingPreKeyProvider()).rebuildSession(bobPeerId).catchError((Object _) {});
      });

      test('buildSession answers with a plain Future<void>', () async {
        final PreKeyBundle bundle = bundleBuilder.buildFromRemoteData(
          peerId: bobPeerId,
          data: await buildProvider().fetchPreKeys(bobPeerId),
        );
        aliceStore.failSessionWrites = true;
        await sessionService.buildSession(bobAddr, bundle).catchError((Object _) {});
        expect(await record(), isNull);
      });

      test('a session answered while the host judges the key is left alone', () async {
        await buildManager(provider: buildProvider()).ensureSession(bobPeerId);
        final FakeIdentityVerifier verifier = FakeIdentityVerifier();
        Uint8List? answered;
        verifier.onJudge = (_) async {
          await bobAnswers();
          answered = await record();
        };
        final InternalSessionManager manager = InternalSessionManager(
          sessionService: SignalSessionService(protocolStore: aliceStore, identityVerifier: verifier),
          preKeyProvider: buildProvider(),
          bundleBuilder: bundleBuilder,
          addressParser: addressParser,
          eventSink: eventStream,
        );
        await manager.restartUnansweredSession(bobPeerId);
        expect(await record(), answered);
      });

      test('a failed key fetch or a failed write keeps the session, and the next call tries again', () async {
        final _FakePreKeyProvider provider = buildProvider();
        await buildManager(provider: provider).ensureSession(bobPeerId);
        final Uint8List? before = await record();
        await expectLater(
          buildManager(provider: _FailingPreKeyProvider()).restartUnansweredSession(bobPeerId),
          throwsA(isA<SessionNotEstablished>()),
        );
        expect(await record(), before);

        final InternalSessionManager manager = buildManager(provider: provider);
        aliceStore.failSessionWrites = true;
        await expectLater(manager.restartUnansweredSession(bobPeerId), throwsA(isA<SessionNotEstablished>()));
        expect(await record(), before);
        aliceStore.failSessionWrites = false;
        await manager.restartUnansweredSession(bobPeerId);
        final Uint8List? restarted = await record();
        expect(restarted, isNot(before));

        // Once it is answered, neither of them does anything.
        await bobAnswers();
        final Uint8List? answered = await record();
        aliceStore.failSessionWrites = true;
        await manager.restartUnansweredSession(bobPeerId);
        await buildManager(provider: _FailingPreKeyProvider()).restartUnansweredSession(bobPeerId);
        expect(await record(), answered);
      });
    });
  });
}
