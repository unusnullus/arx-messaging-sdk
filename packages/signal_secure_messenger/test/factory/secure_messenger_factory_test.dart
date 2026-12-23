import 'dart:convert';
import 'dart:typed_data';

// ignore: depend_on_referenced_packages
// ignore: depend_on_referenced_packages
import 'package:signal_crypto/signal_types.dart';
// ignore: depend_on_referenced_packages
import 'package:signal_crypto/testing.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

import '../fakes/transport_fakes.dart';
import '../fixtures/test_event_types.dart';

InMemoryProtocolStore _newStore() {
  return InMemoryProtocolStore(identityKeyPair: generateIdentityKeyPair(), localAddressId: generateRegistrationId(false));
}

void main() {
  setUpAll(ensureSignalRustLoaded);
  group('SecureMessengerFactory.create', () {
    late SecureMessenger messenger;

    tearDown(() {
      messenger.dispose();
    });

    test('returns a SecureMessenger in the idle connection state', () async {
      messenger = await SecureMessengerFactory.create(
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: FakeOutboundTransport(),
        eventStore: FakeEventStore(),
        protocolStore: _newStore(),
        fetchPreKeys: (String _) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload _) async {},
      );

      expect(messenger, isA<SecureMessenger>());
      expect(messenger.connectionState, equals(CommPipeConnectionState.idle));
    });

    test('exposes pass-through methods (generateEventId works without start)', () async {
      messenger = await SecureMessengerFactory.create(
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: FakeOutboundTransport(),
        eventStore: FakeEventStore(),
        protocolStore: _newStore(),
        fetchPreKeys: (String _) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload _) async {},
      );

      // Smoke-asserts the underlying CommPipe is wired and the merged
      // registry is in scope (`generateEventId` does not depend on
      // event types but does require a wired outbound pipe).
      final String id = await messenger.generateEventId();
      expect(id, isNotEmpty);
    });

    test('encryptPayload propagates fetchPreKeys errors when no session exists', () async {
      // PRD-SSM-01 §A1 failure-mode pin: a `fetchPreKeys` callback that
      // throws must surface to the caller — the package MUST NOT
      // silently swallow upstream HTTP failures.
      messenger = await SecureMessengerFactory.create(
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: FakeOutboundTransport(),
        eventStore: FakeEventStore(),
        protocolStore: _newStore(),
        fetchPreKeys: (String _) async => throw StateError('upstream HTTP down'),
        uploadPreKeys: (PreKeyBatchPayload _) async {},
      );

      await expectLater(messenger.encryptPayload('unknown-peer', Uint8List.fromList(<int>[1, 2, 3])), throwsA(anything));
    });

    test('uniform log config receives at least one messenger-layer log line during wipeAllData', () async {
      // Per-component log slot verification: the simplest deterministic
      // assertion is that `messenger.wipeAllData()` (which logs at
      // info via the `messenger` slot) reaches a uniform-config callback.
      // This pins that the per-component slots actually feed through to
      // `SecureMessengerImpl._onLog`.
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];

      messenger = await SecureMessengerFactory.create(
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: FakeOutboundTransport(),
        eventStore: FakeEventStore(),
        protocolStore: _newStore(),
        fetchPreKeys: (String _) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload _) async {},
        config: SecureMessengerConfig(
          logConfig: SecureMessengerLogConfig.uniform(
            onLog: (LogLevel level, String message) => captured.add((level: level, message: message)),
          ),
        ),
      );

      await messenger.wipeAllData();

      expect(
        captured.any((({LogLevel level, String message}) c) => c.level == LogLevel.info && c.message.contains('wipeAllData')),
        isTrue,
        reason: 'messenger log slot must be reached by wipeAllData()',
      );
    });
  });

  test('create wires the identity verifier to outbound session builds, with the binding (AM-5073)', () async {
    final _RefusingVerifier verifier = _RefusingVerifier();
    final IdentityKeyPair peer = generateIdentityKeyPair();
    final ECKeyPair signed = Curve.generateKeyPair();
    final SignalKyberPreKey kyber = generateKyberPreKey(peer, 1).public;
    final InMemoryProtocolStore store = _newStore();
    final SecureMessenger messenger = await SecureMessengerFactory.create(
      appEventTypeRegistry: kTestEventTypeRegistry,
      inboundTransport: FakeInboundTransport(),
      outboundTransport: FakeOutboundTransport(),
      eventStore: FakeEventStore(),
      protocolStore: store,
      fetchPreKeys: (String _) async => throw UnimplementedError(),
      uploadPreKeys: (PreKeyBatchPayload _) async {},
      identityVerifier: verifier,
    );
    addTearDown(messenger.dispose);

    await expectLater(
      messenger.ensureSessionWithBundle(
        peerId: 'peer',
        identityKey: base64Encode(peer.getPublicKey().serialize()),
        signedPreKey: base64Encode(signed.publicKey.serialize()),
        signedPreKeyId: 1,
        signedPreKeySignature: base64Encode(Curve.calculateSignature(peer.getPrivateKey(), signed.publicKey.serialize())),
        binding: const PeerDeviceBinding(scheme: 'eip712_v1', payload: '{}', signature: '0x00'),
        kyberPreKeyId: kyber.id,
        kyberPreKey: base64Encode(kyber.publicKey),
        kyberPreKeySignature: base64Encode(kyber.signature),
      ),
      throwsA(isA<PeerIdentityRefusedException>()),
    );
    expect(verifier.requests.single.binding!.scheme, 'eip712_v1');
    expect(await store.getIdentity(verifier.requests.single.address), isNull);
  });
}

class _RefusingVerifier implements PeerIdentityVerifier {
  final List<PeerIdentityRequest> requests = <PeerIdentityRequest>[];

  @override
  Future<PeerIdentityDecision> judge(PeerIdentityRequest request) async {
    requests.add(request);
    return PeerIdentityDecision.refuse;
  }

  @override
  void identityReplaced(PeerIdentityReplacement replacement) {}
}
