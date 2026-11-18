import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' show CodecRegistry, CommPipe, Dispatcher, InboundPipe, OutboundPipe, StatusTracker;
import 'package:get_it/get_it.dart';
// ignore: depend_on_referenced_packages
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
import 'package:signal_crypto/signal_crypto.dart' show CryptoEventStream, SignalKeyDatabase;
import 'package:signal_crypto/signal_crypto_codec.dart' show SignalCodec;
import 'package:signal_crypto/signal_crypto_lifecycle.dart' show CryptoKeyManager, FileCryptoService;
import 'package:signal_crypto/testing.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

import '../fakes/transport_fakes.dart';
import '../fixtures/test_event_types.dart';

// ── Tests ────────────────────────────────────────────────────────────

void main() {
  late GetIt locator;

  setUp(() {
    locator = GetIt.asNewInstance();
  });

  tearDown(() async {
    if (locator.isRegistered<SecureMessenger>()) {
      final SecureMessenger messenger = locator<SecureMessenger>();
      messenger.dispose();
    }
    await locator.reset();
  });

  group('SecureMessengerDI', () {
    test('register() puts SecureMessenger into GetIt', () async {
      final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );

      await SecureMessengerDI.register(
        locator,
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: FakeOutboundTransport(),
        eventStore: FakeEventStore(),
        protocolStore: protocolStore,
        fetchPreKeys: (String peerId) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload batch) async {},
      );

      expect(locator.isRegistered<SecureMessenger>(), isTrue);

      final SecureMessenger messenger = locator<SecureMessenger>();
      expect(messenger, isA<SecureMessenger>());
    });

    test('resolved SecureMessenger exposes connection state', () async {
      final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );

      await SecureMessengerDI.register(
        locator,
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: FakeOutboundTransport(),
        eventStore: FakeEventStore(),
        protocolStore: protocolStore,
        fetchPreKeys: (String peerId) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload batch) async {},
      );

      final SecureMessenger messenger = locator<SecureMessenger>();
      expect(messenger.connectionState, equals(CommPipeConnectionState.idle));
    });

    test('register() forwards config to the messenger', () async {
      final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );

      await SecureMessengerDI.register(
        locator,
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: FakeOutboundTransport(),
        eventStore: FakeEventStore(),
        protocolStore: protocolStore,
        fetchPreKeys: (String peerId) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload batch) async {},
        config: const SecureMessengerConfig(batchIntervalMs: 1000, batchMaxSize: 50),
      );

      expect(locator.isRegistered<SecureMessenger>(), isTrue);
    });

    // AM-3011 — the SUBMITTED TTL sweep's kill switch. comm_pipe's own two
    // sites forwarded it, but this app's ONLY path builds a CommPipeConfig
    // literal here, and that literal omitted it — so the knob was unreachable
    // from the app and turning the sweep off still needed a store release,
    // which is the one thing its documentation promises it avoids.
    test('AM-3011 — SecureMessengerConfig.submittedRetention reaches the OutboundPipe', () async {
      final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );

      await SecureMessengerDI.register(
        locator,
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: FakeOutboundTransport(),
        eventStore: FakeEventStore(),
        protocolStore: protocolStore,
        fetchPreKeys: (String _) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload _) async {},
        config: const SecureMessengerConfig(submittedRetention: Duration.zero),
      );

      expect(locator<OutboundPipe>().submittedRetention, Duration.zero);
      // And the default still ships the real TTL, so the knob is opt-in.
      expect(const SecureMessengerConfig().submittedRetention, OutboundPipe.kDefaultSubmittedRetention);
    });

    // C1 (PRD-SSM-01) — unregisterAll teardown completeness.
    group('unregisterAll', () {
      test('removes every singleton register() created and is safe to re-register', () async {
        final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
          identityKeyPair: generateIdentityKeyPair(),
          localAddressId: generateRegistrationId(false),
        );

        await SecureMessengerDI.register(
          locator,
          appEventTypeRegistry: kTestEventTypeRegistry,
          inboundTransport: FakeInboundTransport(),
          outboundTransport: FakeOutboundTransport(),
          eventStore: FakeEventStore(),
          protocolStore: protocolStore,
          fetchPreKeys: (String _) async => throw UnimplementedError(),
          uploadPreKeys: (PreKeyBatchPayload _) async {},
        );

        // Pre-condition: every singleton listed in unregisterAll exists.
        expect(locator.isRegistered<SecureMessenger>(), isTrue);
        expect(locator.isRegistered<EventTypeRegistry>(), isTrue);
        expect(
          locator.isRegistered<CommPipeConnectionState>(),
          isFalse,
          reason: 'CommPipeConnectionState is an enum, not a registered singleton',
        );

        // Stop the messenger gracefully so unregisterAll can drop refs.
        locator<SecureMessenger>().dispose();

        SecureMessengerDI.unregisterAll(locator);

        for (final bool registered in <bool>[
          locator.isRegistered<SecureMessenger>(),
          locator.isRegistered<EventTypeRegistry>(),
          locator.isRegistered<CommPipe>(),
          locator.isRegistered<InboundPipe>(),
          locator.isRegistered<OutboundPipe>(),
          locator.isRegistered<Dispatcher>(),
          locator.isRegistered<StatusTracker>(),
          locator.isRegistered<CodecRegistry>(),
          locator.isRegistered<FileCryptoService>(),
          locator.isRegistered<CryptoKeyManager>(),
          locator.isRegistered<SignalCodec>(),
          locator.isRegistered<CryptoEventStream>(),
        ]) {
          expect(registered, isFalse);
        }

        // Post-condition: a fresh register() works on the cleaned locator.
        await SecureMessengerDI.register(
          locator,
          appEventTypeRegistry: kTestEventTypeRegistry,
          inboundTransport: FakeInboundTransport(),
          outboundTransport: FakeOutboundTransport(),
          eventStore: FakeEventStore(),
          protocolStore: protocolStore,
          fetchPreKeys: (String _) async => throw UnimplementedError(),
          uploadPreKeys: (PreKeyBatchPayload _) async {},
        );
        expect(locator.isRegistered<SecureMessenger>(), isTrue);
      });
    });

    // C2 (PRD-SSM-01) — protocolStoreDbPath flow.
    group('protocolStoreDbPath flow', () {
      test('opens a SignalKeyDatabase + SqliteProtocolStore from disk and wires wipeProtocolStore', () async {
        final Directory tmp = await Directory.systemTemp.createTemp('ssm_c2_');
        final String dbPath = '${tmp.path}/signal_keys.db';
        addTearDown(() async {
          if (locator.isRegistered<SecureMessenger>()) {
            await locator<SecureMessenger>().shutdown();
          }
          await SignalKeyDatabase.closeForPath(dbPath);
          await tmp.delete(recursive: true);
        });

        await SecureMessengerDI.register(
          locator,
          appEventTypeRegistry: kTestEventTypeRegistry,
          inboundTransport: FakeInboundTransport(),
          outboundTransport: FakeOutboundTransport(),
          eventStore: FakeEventStore(),
          protocolStoreDbPath: dbPath,
          localRegistrationId: 12345,
          fetchPreKeys: (String _) async => throw UnimplementedError(),
          uploadPreKeys: (PreKeyBatchPayload _) async {},
        );

        // The DB file is created lazily on first open — assert the
        // path-based flow reached open() and produced a DB on disk.
        expect(File(dbPath).existsSync(), isTrue);

        // wipeProtocolStore must be wired: SecureMessenger.wipeAllData()
        // forwards to it. The fake event store accepts clear() calls
        // without complaint, so this exercises the full chain.
        await locator<SecureMessenger>().wipeAllData();
      });
    });

    // C3 (PRD-SSM-01) — eventStoreDbPath flow.
    group('eventStoreDbPath flow', () {
      test('opens an EventStoreSqlite from disk', () async {
        final Directory tmp = await Directory.systemTemp.createTemp('ssm_c3_');
        final String dbPath = '${tmp.path}/events.db';
        addTearDown(() async {
          if (locator.isRegistered<SecureMessenger>()) {
            await locator<SecureMessenger>().shutdown();
          }
          await tmp.delete(recursive: true);
        });

        final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
          identityKeyPair: generateIdentityKeyPair(),
          localAddressId: generateRegistrationId(false),
        );

        await SecureMessengerDI.register(
          locator,
          appEventTypeRegistry: kTestEventTypeRegistry,
          inboundTransport: FakeInboundTransport(),
          outboundTransport: FakeOutboundTransport(),
          eventStoreDbPath: dbPath,
          protocolStore: protocolStore,
          fetchPreKeys: (String _) async => throw UnimplementedError(),
          uploadPreKeys: (PreKeyBatchPayload _) async {},
        );

        expect(File(dbPath).existsSync(), isTrue);
        expect(locator.isRegistered<SecureMessenger>(), isTrue);
      });
    });

    // C4 (PRD-SSM-01) — register() asserts that one of (eventStore,
    // eventStoreDbPath) and one of (protocolStore, protocolStoreDbPath)
    // is supplied. This invariant is the only thing keeping callers
    // from building an invalid messenger silently.
    group('assert guards', () {
      test('throws when neither eventStore nor eventStoreDbPath is given', () async {
        final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
          identityKeyPair: generateIdentityKeyPair(),
          localAddressId: generateRegistrationId(false),
        );

        await expectLater(
          SecureMessengerDI.register(
            locator,
            appEventTypeRegistry: kTestEventTypeRegistry,
            inboundTransport: FakeInboundTransport(),
            outboundTransport: FakeOutboundTransport(),
            protocolStore: protocolStore,
            fetchPreKeys: (String _) async => throw UnimplementedError(),
            uploadPreKeys: (PreKeyBatchPayload _) async {},
          ),
          throwsA(isA<AssertionError>()),
        );
      });

      test('throws when neither protocolStore nor protocolStoreDbPath is given', () async {
        await expectLater(
          SecureMessengerDI.register(
            locator,
            appEventTypeRegistry: kTestEventTypeRegistry,
            inboundTransport: FakeInboundTransport(),
            outboundTransport: FakeOutboundTransport(),
            eventStore: FakeEventStore(),
            fetchPreKeys: (String _) async => throw UnimplementedError(),
            uploadPreKeys: (PreKeyBatchPayload _) async {},
          ),
          throwsA(isA<AssertionError>()),
        );
      });
    });

    // C5 (PRD-SSM-01) — encryptionPolicy null auto-derivation.
    // When the caller passes no policy, the DI MUST auto-derive one
    // from the merged registry: exactly the wire values whose EventType
    // has `encrypt == false` go into `plaintextEventTypes`. Other
    // values (encrypt == true) stay encrypted by default.
    group('encryptionPolicy auto-derivation', () {
      test('omitting encryptionPolicy treats SignalEventTypes.lowPrekeysCount as plaintext (encrypt=false in registry)', () async {
        // Build a registry whose only app types are encrypted, so the
        // merged registry's only plaintext type is the auto-included
        // SignalEventTypes.lowPrekeysCount (encrypt=false). The
        // resolved messenger MUST be able to decode a plaintext
        // low-prekeys-count event without first having a session.
        final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
          identityKeyPair: generateIdentityKeyPair(),
          localAddressId: generateRegistrationId(false),
        );

        await SecureMessengerDI.register(
          locator,
          appEventTypeRegistry: kTestEventTypeRegistry,
          inboundTransport: FakeInboundTransport(),
          outboundTransport: FakeOutboundTransport(),
          eventStore: FakeEventStore(),
          protocolStore: protocolStore,
          fetchPreKeys: (String _) async => throw UnimplementedError(),
          uploadPreKeys: (PreKeyBatchPayload _) async {},
        );

        // Pin: the EncryptionPolicy used is observable through the
        // SignalCodec singleton wired into the locator. We assert
        // shouldEncrypt() returns the right answer for the two key
        // wire values: lowPrekeysCount (plaintext) and a concrete
        // encrypted app type (still encrypted).
        final SignalCodec codec = locator<SignalCodec>();

        // Plain DTOs from the registry that pin the boundary:
        // lowPrekeysCount.encrypt == false → goes into plaintext set.
        // TestEventTypes.directMessage.encrypt == true → not plaintext.
        // SignalCodec uses the policy via shouldEncrypt(). We don't
        // have a public getter for the policy itself, so encode a
        // throwaway payload for each type and check the output is
        // distinguishable: the encrypted path must call into
        // session establishment (which here throws via
        // UnimplementedError), while the plaintext path must
        // succeed.
        final String plaintextEncoded = await codec.encode(
          const <String, dynamic>{'count': 5},
          recipientId: 'peer',
          eventTypeWireValue: SignalEventTypes.lowPrekeysCount.wireValue,
        );
        expect(plaintextEncoded, isNotEmpty);

        // Encrypted path: must reach the prekey fetch (which throws
        // UnimplementedError), confirming `shouldEncrypt` returned
        // true and the encryption branch was taken.
        await expectLater(
          codec.encode(const <String, dynamic>{'k': 'v'}, recipientId: 'peer', eventTypeWireValue: TestEventTypes.directMessage.wireValue),
          throwsA(anything),
        );
      });

      test('explicit encryptionPolicy is honoured over the auto-derived one', () async {
        // Override that contradicts the registry: declare
        // directMessage as plaintext even though its EventType says
        // encrypt=true. The DI must respect the caller-supplied
        // policy verbatim.
        final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
          identityKeyPair: generateIdentityKeyPair(),
          localAddressId: generateRegistrationId(false),
        );

        await SecureMessengerDI.register(
          locator,
          appEventTypeRegistry: kTestEventTypeRegistry,
          inboundTransport: FakeInboundTransport(),
          outboundTransport: FakeOutboundTransport(),
          eventStore: FakeEventStore(),
          protocolStore: protocolStore,
          fetchPreKeys: (String _) async => throw UnimplementedError(),
          uploadPreKeys: (PreKeyBatchPayload _) async {},
          encryptionPolicy: EncryptionPolicy(plaintextEventTypes: <String>{TestEventTypes.directMessage.wireValue}),
        );

        final SignalCodec codec = locator<SignalCodec>();

        // Now the encrypted-by-default app type SHOULD encode as
        // plaintext (no session establishment, no prekey fetch).
        final String result = await codec.encode(
          const <String, dynamic>{'k': 'v'},
          recipientId: 'peer',
          eventTypeWireValue: TestEventTypes.directMessage.wireValue,
        );
        expect(result, isNotEmpty);
      });
    });
  });
}
