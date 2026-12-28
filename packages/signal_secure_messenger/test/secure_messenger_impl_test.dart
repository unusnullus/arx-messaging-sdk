import 'dart:async';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart' show SignalEventTypes, SecureMessengerSuspendOutcome;
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/adapters/crypto_event_adapter.dart';
import 'package:signal_secure_messenger/src/adapters/crypto_payload_adapter.dart';
import 'package:signal_secure_messenger/src/adapters/crypto_prekey_adapter.dart';
import 'package:signal_secure_messenger/src/adapters/crypto_registration_adapter.dart';
import 'package:signal_secure_messenger/src/adapters/crypto_session_adapter.dart';
import 'package:signal_secure_messenger/src/adapters/file_encryption_service_impl.dart';
import 'package:signal_secure_messenger/src/secure_messenger_impl.dart';

import 'fixtures/test_event_types.dart';

// ── Fakes ──────────────────────────────────────────────────────────

class _FakeCommPipe implements CommPipe {
  final Map<EventChannel, StreamController<Envelope>> _controllers = <EventChannel, StreamController<Envelope>>{};
  int clearStoreCallCount = 0;
  Object? clearStoreError;
  final Completer<InboundQueueSettlementResult> checkedSettlement = Completer<InboundQueueSettlementResult>();
  String? checkedEventId;

  @override
  Future<InboundQueueSettlementResult> confirmInboundCommittedChecked(String eventId) {
    checkedEventId = eventId;
    return checkedSettlement.future;
  }

  // PRD-235 IT-3 — a real connection state so SecureMessengerImpl.start()'s
  // "no-op when already connected" guard can be exercised. `connected` after a
  // successful start(), `disconnected` after stop().
  CommPipeConnectionState _connectionState = CommPipeConnectionState.idle;
  bool _stopRequested = false;

  @override
  CommPipeConnectionState get connectionState => _connectionState;

  /// Number of times [start] has been invoked. Used by PRD-97 §3.F
  /// idempotency tests to assert that concurrent [SecureMessenger.start]
  /// callers coalesce onto a single underlying transport connect.
  int startCallCount = 0;

  /// When set, [start] awaits this completer before returning. Allows
  /// tests to drive a deterministic in-flight window during which a
  /// second concurrent [start] is observed as a no-op.
  Completer<void>? pendingStart;

  /// When set, [start] throws this on the next invocation and clears
  /// itself. Lets the PRD-97 §3.F forward-progress test drive a synchronous
  /// transport failure without juggling unhandled-error semantics.
  Object? failNextStart;

  // Captures the SendOptions from the most recent send() call.
  SendOptions? lastSendOptions;

  /// PRD-125 §9.2.2 — captures invocations of [drainPending] so the
  /// facade-level passthrough test can assert the messenger forwards
  /// the call.
  int drainPendingCallCount = 0;
  Duration? lastDrainPendingTimeout;

  /// Configurable return value for [drainPending] — defaults to 0,
  /// can be overridden per-test to assert the count is propagated
  /// back to the [SecureMessenger.drainPending] caller.
  int drainPendingResult = 0;
  int resumeFromSuspendCallCount = 0;

  StreamController<Envelope> controllerFor(EventChannel channel) {
    return _controllers.putIfAbsent(channel, () => StreamController<Envelope>.broadcast());
  }

  @override
  Future<void> start() async {
    startCallCount++;
    _stopRequested = false;
    final Object? toThrow = failNextStart;
    if (toThrow != null) {
      failNextStart = null;
      throw toThrow;
    }
    final Completer<void>? gate = pendingStart;
    if (gate != null) {
      await gate.future;
    }
    // A stop() during the in-flight connect wins — don't mark connected.
    if (!_stopRequested) {
      _connectionState = CommPipeConnectionState.connected;
    }
  }

  @override
  void stop() {
    _stopRequested = true;
    _connectionState = CommPipeConnectionState.disconnected;
  }

  @override
  Future<CommPipeSuspendOutcome> quiesceForSuspend({
    bool stopTransports = true,
    bool haltInboundPass = false,
    Duration drainTimeout = const Duration(seconds: 2),
  }) async {
    if (stopTransports) {
      stop();
    }
    return const CommPipeSuspendOutcome(drained: true, checkpointed: true, elapsedMs: 0);
  }

  @override
  Future<void> resumeFromSuspend() async {
    resumeFromSuspendCallCount++;
  }

  @override
  Future<void> reclaimWal({bool truncate = false}) async {}

  @override
  void dispose() {
    for (final StreamController<Envelope> c in _controllers.values) {
      c.close();
    }
  }

  @override
  Future<void> shutdown({Duration grace = OutboundPipe.kDefaultShutdownGrace}) async {}

  @override
  Future<Map<String, SendTicket>> send({
    required EventType type,
    required Map<String, dynamic> payload,
    required List<String> recipients,
    Map<String, dynamic> metadata = const <String, dynamic>{},
    String? eventId,
    SendOptions options = SendOptions.defaults,
  }) async {
    lastSendOptions = options;
    return <String, SendTicket>{};
  }

  @override
  Future<void> clearStore() async {
    clearStoreCallCount++;
    final Object? err = clearStoreError;
    if (err != null) {
      throw err;
    }
  }

  @override
  Future<int> drainPending({Duration timeout = const Duration(seconds: 5)}) async {
    drainPendingCallCount++;
    lastDrainPendingTimeout = timeout;
    return drainPendingResult;
  }

  @override
  Stream<Envelope> on(EventChannel channel, {Set<EventType>? types}) {
    final StreamController<Envelope> controller = controllerFor(channel);
    if (types == null || types.isEmpty) {
      return controller.stream;
    }
    return controller.stream.where((Envelope e) => types.contains(e.type));
  }

  @override
  dynamic noSuchMethod(Invocation invocation) => null;
}

class _FakeCryptoKeyManager implements CryptoKeyManager {
  int replenishCallCount = 0;

  /// Local OPK pool size reported by [oneTimePreKeyCount]. Defaults healthy
  /// (>= the messenger's watermark) so the IT-7 start self-check does NOT fire
  /// replenish in unrelated tests; set it low to exercise the top-up path.
  int preKeyCount = 100;

  /// AM-1261 — optional gate holding [generatePreKeyBatch] open so a test can
  /// fire concurrent replenish triggers and assert they coalesce onto a single
  /// in-flight run. Null = ungated. [peakConcurrentGenerates] records the most
  /// generate calls that were ever in-flight at once.
  Completer<void>? generateGate;
  int _concurrentGenerates = 0;
  int peakConcurrentGenerates = 0;

  @override
  Future<PreKeyBatchPayload> generatePreKeyBatch({int count = 100}) async {
    replenishCallCount++;
    _concurrentGenerates++;
    if (_concurrentGenerates > peakConcurrentGenerates) {
      peakConcurrentGenerates = _concurrentGenerates;
    }
    final Completer<void>? gate = generateGate;
    if (gate != null) {
      await gate.future;
    }
    _concurrentGenerates--;
    return const PreKeyBatchPayload(preKeys: <OneTimePreKeyEntry>[OneTimePreKeyEntry(id: 1, publicKey: 'pk-1')]);
  }

  @override
  Future<void> commitPreKeyBatch(PreKeyBatchPayload batch) async {}

  @override
  Future<int> oneTimePreKeyCount() async {
    poolChecks++;
    return preKeyCount;
  }

  int poolChecks = 0;

  /// AM-1809 — a Kyber-capable device also keeps a one-time Kyber pool.
  bool kyberCapable = false;
  int kyberCount = 100;

  @override
  Future<bool> isKyberCapable() async => kyberCapable;

  @override
  Future<int> kyberPreKeyCount() async => kyberCount;

  @override
  dynamic noSuchMethod(Invocation invocation) => throw UnimplementedError();
}

class _FakeCryptoEventStream implements CryptoEventStream {
  @override
  Stream<CryptoEvent> get events => const Stream<CryptoEvent>.empty();
}

class _FakeFileCryptoService implements FileCryptoService {
  @override
  dynamic noSuchMethod(Invocation invocation) => null;
}

// CryptoSessionAdapter requires a real SignalCodec which has heavy
// constructor deps. We use a thin fake that satisfies the type
// without constructing real crypto objects.
class _FakeCryptoSessionAdapter implements CryptoSessionAdapter {
  @override
  dynamic noSuchMethod(Invocation invocation) => null;
}

class _FakeCryptoPayloadAdapter implements CryptoPayloadAdapter {
  @override
  dynamic noSuchMethod(Invocation invocation) => null;
}

// ── Helpers ────────────────────────────────────────────────────────

SecureMessengerImpl _buildMessenger({
  required _FakeCommPipe commPipe,
  required CryptoPreKeyAdapter preKeys,
  required _FakeCryptoKeyManager keyManager,
  Future<void> Function()? wipeProtocolStore,
  LogFn? onLog,
  int lowPreKeyWatermark = 20,
  // Zero backoff so the IT-7 retry ladder resolves within a test tick.
  Duration preKeyReplenishBackoff = Duration.zero,
  Future<bool> Function()? shouldResyncPreKeys,
  Future<void> Function()? onPreKeyResyncComplete,
}) {
  return SecureMessengerImpl(
    commPipe: commPipe,
    registration: CryptoRegistrationAdapter(keyManager: keyManager),
    preKeys: preKeys,
    session: _FakeCryptoSessionAdapter(),
    events: CryptoEventAdapter(cryptoEventStream: _FakeCryptoEventStream()),
    payload: _FakeCryptoPayloadAdapter(),
    fileEncryption: FileEncryptionServiceImpl(fileCrypto: _FakeFileCryptoService()),
    wipeProtocolStore: wipeProtocolStore,
    onLog: onLog,
    lowPreKeyWatermark: lowPreKeyWatermark,
    preKeyReplenishBackoff: preKeyReplenishBackoff,
    shouldResyncPreKeys: shouldResyncPreKeys,
    onPreKeyResyncComplete: onPreKeyResyncComplete,
  );
}

// ── Tests ──────────────────────────────────────────────────────────

void main() {
  late _FakeCommPipe fakeCommPipe;
  late _FakeCryptoKeyManager fakeKeyManager;
  late int uploadCallCount;
  late SecureMessengerImpl messenger;

  setUp(() {
    fakeCommPipe = _FakeCommPipe();
    fakeKeyManager = _FakeCryptoKeyManager();
    uploadCallCount = 0;

    final CryptoPreKeyAdapter preKeys = CryptoPreKeyAdapter(
      keyManager: fakeKeyManager,
      uploadPreKeys: (PreKeyBatchPayload batch) async {
        uploadCallCount++;
      },
    );

    messenger = _buildMessenger(commPipe: fakeCommPipe, preKeys: preKeys, keyManager: fakeKeyManager);
  });

  tearDown(() {
    messenger.dispose();
  });

  test('checked queue settlement waits for the pipe and forwards its result', () async {
    final CheckedInboundQueueSettlement checked = messenger;
    bool finished = false;
    final Future<InboundQueueSettlementResult> result = checked.confirmInboundCommittedChecked('checked');
    unawaited(result.then((_) => finished = true));
    await Future<void>.value();
    expect(fakeCommPipe.checkedEventId, 'checked');
    expect(finished, isFalse);
    fakeCommPipe.checkedSettlement.complete(InboundQueueSettlementResult.alreadySettled);
    expect(await result, InboundQueueSettlementResult.alreadySettled);
  });

  test('checked queue settlement surfaces a failed pipe barrier', () async {
    final Future<void> assertion = expectLater(
      messenger.confirmInboundCommittedChecked('checked'),
      throwsA(isA<InboundQueueSettlementFailed>()),
    );
    fakeCommPipe.checkedSettlement.completeError(const InboundQueueSettlementFailed());
    await assertion;
  });

  group('idempotent start (PRD-97 §3.F)', () {
    test('two concurrent start() calls coalesce to a single underlying CommPipe.start()', () async {
      fakeCommPipe.pendingStart = Completer<void>();

      // Kick off two concurrent start() calls. The PRD-97 §3.F invariant
      // is that both share the same in-flight future and only one
      // CommPipe.start() runs to completion underneath.
      final Future<void> first = messenger.start();
      final Future<void> second = messenger.start();

      // Let the start() bodies run up to the gate.
      await Future<void>.delayed(Duration.zero);

      expect(fakeCommPipe.startCallCount, equals(1), reason: 'concurrent start() must dedupe');

      fakeCommPipe.pendingStart!.complete();
      await first;
      await second;

      expect(fakeCommPipe.startCallCount, equals(1), reason: 'second start() must not re-invoke CommPipe.start()');
    });

    test('start() while already connected is a no-op; a fresh start after disconnect reconnects', () async {
      await messenger.start();
      expect(fakeCommPipe.startCallCount, equals(1));
      expect(fakeCommPipe.connectionState, equals(CommPipeConnectionState.connected));

      // PRD-235 IT-3 — start() while ALREADY connected must NOT tear down and
      // reconnect. AppLifecycleTracker fires start() on every `resumed`; the old
      // "always reconnect" behaviour re-ran InboundPipe.start()/requeueInFlight
      // each time and manufactured the duplicate storm.
      await messenger.start();
      expect(fakeCommPipe.startCallCount, equals(1), reason: 'already connected → no-op');

      // A genuine reconnect after a disconnect still proceeds — PRD-97 §3.F
      // forward-progress is preserved.
      messenger.stop();
      await messenger.start();
      expect(fakeCommPipe.startCallCount, equals(2), reason: 'disconnected → reconnect');
    });

    test('a fresh start() after an in-flight error retries the transport (forward-progress invariant)', () async {
      // PRD-97 §3.F: failure-mode test scoped to forward-progress.
      // Failing the first start with a sync rejection from the fake
      // commits the in-flight reference, then a follow-up start() MUST
      // be allowed to retry. We complete the gate synchronously to
      // avoid juggling unhandled-error semantics from a deferred
      // Completer.completeError dispatch (which dart:test surfaces as a
      // top-level zone error before listeners attach).
      fakeCommPipe.failNextStart = StateError('transport down');

      Object? firstError;
      try {
        await messenger.start();
      } catch (e) {
        firstError = e;
      }
      expect(firstError, isA<StateError>(), reason: 'caller MUST see the transport error');

      // After the in-flight future settles (with error) a subsequent
      // start() must be allowed to retry the underlying transport.
      await messenger.start();
      expect(fakeCommPipe.startCallCount, equals(2));
    });

    test('stop() during in-flight start() clears coalescing so the next start() reconnects', () async {
      fakeCommPipe.pendingStart = Completer<void>();

      final Future<void> first = messenger.start();
      await Future<void>.delayed(Duration.zero);
      expect(fakeCommPipe.startCallCount, equals(1));

      messenger.stop();

      fakeCommPipe.pendingStart!.complete();
      await first.catchError((Object _) {});

      await messenger.start();
      expect(fakeCommPipe.startCallCount, equals(2));
    });

    for (final (String name, void Function(SecureMessengerImpl) end) in <(String, void Function(SecureMessengerImpl))>[
      ('stop', (SecureMessengerImpl m) => m.stop()),
      ('quiesceForSuspend', (SecureMessengerImpl m) => unawaited(m.quiesceForSuspend())),
      ('shutdown', (SecureMessengerImpl m) => unawaited(m.shutdown().catchError((Object _) {}))),
    ]) {
      test('$name() during a start: it does not go on with the pre-keys', () async {
        fakeCommPipe.pendingStart = Completer<void>();
        final Future<void> first = messenger.start();
        await pumpEventQueue();
        end(messenger);
        fakeCommPipe.pendingStart!.complete();
        await first;
        await pumpEventQueue();
        expect(fakeKeyManager.poolChecks, 0);
        expect(fakeCommPipe.controllerFor(EventChannel.other).hasListener, isFalse);
      });
    }

    test('stop() and start() during a start: only the last one goes on with the pre-keys', () async {
      fakeCommPipe.pendingStart = Completer<void>();
      final Future<void> first = messenger.start();
      await pumpEventQueue();
      messenger.stop();
      final Future<void> second = messenger.start();
      fakeCommPipe.pendingStart!.complete();
      await Future.wait(<Future<void>>[first, second]);
      await pumpEventQueue();
      expect((fakeCommPipe.startCallCount, fakeKeyManager.poolChecks), (2, 1));
      expect(fakeCommPipe.controllerFor(EventChannel.other).hasListener, isTrue);

      messenger.stop();
      expect(fakeCommPipe.controllerFor(EventChannel.other).hasListener, isFalse);
    });
  });

  group('pre-key auto-replenishment', () {
    test('start() subscribes to lowPrekeysCount and triggers replenishment', () async {
      await messenger.start();

      fakeCommPipe
          .controllerFor(EventChannel.other)
          .add(
            Envelope(
              id: 'lpk-1',
              type: SignalEventTypes.lowPrekeysCount,
              payload: const <String, dynamic>{},
              sender: 'server',
              timestamp: 1000,
            ),
          );

      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(fakeKeyManager.replenishCallCount, equals(1));
      expect(uploadCallCount, equals(1));
    });

    test('AM-1261 — concurrent low_prekeys pushes coalesce onto a single replenish run', () async {
      // Hold the first replenish open so a second trigger arrives while it is
      // still in flight — the exact overlap that used to mint two batches with
      // the same ids and corrupt the server/local pool.
      fakeKeyManager.generateGate = Completer<void>();
      await messenger.start();

      final StreamController<Envelope> channel = fakeCommPipe.controllerFor(EventChannel.other);
      channel.add(
        Envelope(id: 'lpk-a', type: SignalEventTypes.lowPrekeysCount, payload: const <String, dynamic>{}, sender: 'server', timestamp: 1),
      );
      channel.add(
        Envelope(id: 'lpk-b', type: SignalEventTypes.lowPrekeysCount, payload: const <String, dynamic>{}, sender: 'server', timestamp: 2),
      );

      await Future<void>.delayed(const Duration(milliseconds: 50));

      // Only one generate is in flight; the second push coalesced onto it.
      expect(fakeKeyManager.replenishCallCount, equals(1), reason: 'second concurrent trigger must not start a 2nd replenish');
      expect(fakeKeyManager.peakConcurrentGenerates, equals(1), reason: 'two replenish runs must never overlap');

      // Release the in-flight run; both handlers settle.
      fakeKeyManager.generateGate!.complete();
      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(fakeKeyManager.replenishCallCount, equals(1), reason: 'the coalesced trigger did not start a run on completion');

      // A fresh push after completion is free to start a new run — the mutex
      // releases once the in-flight run finishes.
      fakeKeyManager.generateGate = null;
      channel.add(
        Envelope(id: 'lpk-c', type: SignalEventTypes.lowPrekeysCount, payload: const <String, dynamic>{}, sender: 'server', timestamp: 3),
      );
      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(fakeKeyManager.replenishCallCount, equals(2), reason: 'replenish resumes after the in-flight run releases');
    });

    test('AM-1261 — one-time OTP resync forces a full replenish on start when the host gate allows it', () async {
      // Pool is healthy (100 ≥ watermark), so the start self-check never
      // replenishes — any generate/upload here is the forced resync alone.
      bool needsResync = true;
      int resyncCompleteCalls = 0;
      int resyncUploads = 0;

      final CryptoPreKeyAdapter preKeysAdapter = CryptoPreKeyAdapter(
        keyManager: fakeKeyManager,
        uploadPreKeys: (PreKeyBatchPayload _) async => resyncUploads++,
      );
      final SecureMessengerImpl resyncMessenger = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: preKeysAdapter,
        keyManager: fakeKeyManager,
        shouldResyncPreKeys: () async => needsResync,
        onPreKeyResyncComplete: () async {
          resyncCompleteCalls++;
          needsResync = false;
        },
      );

      await resyncMessenger.start();
      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(
        fakeKeyManager.replenishCallCount,
        equals(1),
        reason: 'resync forces one full generate→upload→commit — never a re-upload of the depleted local remainder',
      );
      expect(resyncUploads, equals(1), reason: 'the freshly generated batch was uploaded exactly once');
      expect(resyncCompleteCalls, equals(1), reason: 'the done-flag callback fired once');

      resyncMessenger.dispose();
    });

    test('AM-1261 — no resync when the host gate reports it is already done', () async {
      int resyncUploads = 0;
      final CryptoPreKeyAdapter preKeysAdapter = CryptoPreKeyAdapter(
        keyManager: fakeKeyManager,
        uploadPreKeys: (PreKeyBatchPayload _) async => resyncUploads++,
      );
      final SecureMessengerImpl resyncMessenger = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: preKeysAdapter,
        keyManager: fakeKeyManager,
        shouldResyncPreKeys: () async => false,
      );

      await resyncMessenger.start();
      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(resyncUploads, equals(0), reason: 'resync must not run once the host reports it is done');
      expect(fakeKeyManager.replenishCallCount, equals(0), reason: 'a healthy pool + done gate means no generate at all');
      resyncMessenger.dispose();
    });

    test('non-lowPrekeysCount system events do not trigger replenishment', () async {
      await messenger.start();

      fakeCommPipe
          .controllerFor(EventChannel.other)
          .add(Envelope(id: 'ack-1', type: EventType.commPipeAck, payload: const <String, dynamic>{}, sender: 'server', timestamp: 1000));

      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(fakeKeyManager.replenishCallCount, equals(0));
      expect(uploadCallCount, equals(0));
    });

    test('stop() cancels pre-key subscription', () async {
      await messenger.start();
      messenger.stop();

      fakeCommPipe
          .controllerFor(EventChannel.other)
          .add(
            Envelope(
              id: 'lpk-2',
              type: SignalEventTypes.lowPrekeysCount,
              payload: const <String, dynamic>{},
              sender: 'server',
              timestamp: 2000,
            ),
          );

      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(fakeKeyManager.replenishCallCount, equals(0));
    });

    test('shutdown() cancels pre-key subscription', () async {
      await messenger.start();
      await messenger.shutdown();

      fakeCommPipe
          .controllerFor(EventChannel.other)
          .add(
            Envelope(
              id: 'lpk-3',
              type: SignalEventTypes.lowPrekeysCount,
              payload: const <String, dynamic>{},
              sender: 'server',
              timestamp: 3000,
            ),
          );

      await Future<void>.delayed(const Duration(milliseconds: 50));

      expect(fakeKeyManager.replenishCallCount, equals(0));
    });

    test('replenishment failure does not crash the messenger', () async {
      final CryptoPreKeyAdapter failingPreKeys = CryptoPreKeyAdapter(
        keyManager: fakeKeyManager,
        uploadPreKeys: (PreKeyBatchPayload batch) async {
          throw Exception('upload failed');
        },
      );

      final SecureMessengerImpl failMessenger = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: failingPreKeys,
        keyManager: fakeKeyManager,
      );

      await failMessenger.start();

      fakeCommPipe
          .controllerFor(EventChannel.other)
          .add(
            Envelope(
              id: 'lpk-fail',
              type: SignalEventTypes.lowPrekeysCount,
              payload: const <String, dynamic>{},
              sender: 'server',
              timestamp: 4000,
            ),
          );

      await Future<void>.delayed(const Duration(milliseconds: 50));

      // PRD-235 IT-7 — a persistent failure is now RETRIED on a backoff ladder
      // (was: swallowed after a single attempt). The point of this test is that
      // the retries exhaust gracefully without crashing the messenger.
      expect(fakeKeyManager.replenishCallCount, greaterThan(1));

      failMessenger.dispose();
    });

    // B3 — failure path must surface via _onLog at error level so
    // operators can see why pre-key replenishment stopped working.
    test('replenishment failure logs at LogLevel.error via _onLog', () async {
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];

      final CryptoPreKeyAdapter failingPreKeys = CryptoPreKeyAdapter(
        keyManager: fakeKeyManager,
        uploadPreKeys: (PreKeyBatchPayload batch) async {
          throw Exception('upload failed');
        },
      );

      final SecureMessengerImpl failMessenger = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: failingPreKeys,
        keyManager: fakeKeyManager,
        onLog: (LogLevel level, String message) => captured.add((level: level, message: message)),
      );

      await failMessenger.start();

      fakeCommPipe
          .controllerFor(EventChannel.other)
          .add(
            Envelope(
              id: 'lpk-log',
              type: SignalEventTypes.lowPrekeysCount,
              payload: const <String, dynamic>{},
              sender: 'server',
              timestamp: 5000,
            ),
          );

      await Future<void>.delayed(const Duration(milliseconds: 50));

      final Iterable<({LogLevel level, String message})> errors = captured.where(
        (({LogLevel level, String message}) c) =>
            c.level == LogLevel.error && c.message.contains('SecureMessengerImpl._onLowPrekeys failed'),
      );
      expect(errors, hasLength(1));
      expect(captured.toString(), isNot(contains('upload failed')));

      failMessenger.dispose();
    });
  });

  group('PRD-235 IT-7 — proactive OPK replenishment', () {
    test('start() replenishes when the local OPK pool is below the watermark', () async {
      fakeKeyManager.preKeyCount = 5; // below the default watermark (20)
      final CryptoPreKeyAdapter preKeys = CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {});
      final SecureMessengerImpl m = _buildMessenger(commPipe: fakeCommPipe, preKeys: preKeys, keyManager: fakeKeyManager);

      await m.start();
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(fakeKeyManager.replenishCallCount, 1);
      m.dispose();
    });

    test('start() does NOT replenish when the pool is healthy', () async {
      fakeKeyManager.preKeyCount = 100; // >= watermark
      final CryptoPreKeyAdapter preKeys = CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {});
      final SecureMessengerImpl m = _buildMessenger(commPipe: fakeCommPipe, preKeys: preKeys, keyManager: fakeKeyManager);

      await m.start();
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(fakeKeyManager.replenishCallCount, 0);
      m.dispose();
    });

    test('AM-1809: start() replenishes when only the Kyber pool of a Kyber-capable device is low', () async {
      fakeKeyManager.preKeyCount = 100;
      fakeKeyManager.kyberCapable = true;
      fakeKeyManager.kyberCount = 3;
      final CryptoPreKeyAdapter preKeys = CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {});
      final SecureMessengerImpl m = _buildMessenger(commPipe: fakeCommPipe, preKeys: preKeys, keyManager: fakeKeyManager);

      await m.start();
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(fakeKeyManager.replenishCallCount, 1);
      m.dispose();
    });

    test('AM-1809: a device without Kyber keys ignores the Kyber pool', () async {
      fakeKeyManager.preKeyCount = 100;
      fakeKeyManager.kyberCapable = false;
      fakeKeyManager.kyberCount = 0;
      final CryptoPreKeyAdapter preKeys = CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {});
      final SecureMessengerImpl m = _buildMessenger(commPipe: fakeCommPipe, preKeys: preKeys, keyManager: fakeKeyManager);

      await m.start();
      await Future<void>.delayed(const Duration(milliseconds: 10));

      expect(fakeKeyManager.replenishCallCount, 0);
      m.dispose();
    });

    test('low-prekeys push retries a transient failure and then succeeds', () async {
      fakeKeyManager.preKeyCount = 100; // start self-check stays quiet; isolate the push path
      int uploadAttempts = 0;
      final CryptoPreKeyAdapter flaky = CryptoPreKeyAdapter(
        keyManager: fakeKeyManager,
        uploadPreKeys: (PreKeyBatchPayload _) async {
          uploadAttempts++;
          if (uploadAttempts < 2) {
            throw Exception('transient 502');
          }
        },
      );
      final SecureMessengerImpl m = _buildMessenger(commPipe: fakeCommPipe, preKeys: flaky, keyManager: fakeKeyManager);

      await m.start();
      fakeCommPipe
          .controllerFor(EventChannel.other)
          .add(
            Envelope(
              id: 'lpk-retry',
              type: SignalEventTypes.lowPrekeysCount,
              payload: const <String, dynamic>{},
              sender: 'server',
              timestamp: 1,
            ),
          );
      await Future<void>.delayed(const Duration(milliseconds: 20));

      // Failed once, retried on the backoff ladder, then succeeded.
      expect(uploadAttempts, 2);
      m.dispose();
    });
  });

  group('wipeAllData', () {
    test('clears CommPipe store and protocol store in order', () async {
      final List<String> calls = <String>[];
      fakeCommPipe.clearStoreCallCount = 0;
      final SecureMessengerImpl wipeMessenger = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {}),
        keyManager: fakeKeyManager,
        wipeProtocolStore: () async {
          calls.add('protocol');
        },
      );

      await wipeMessenger.wipeAllData();

      expect(fakeCommPipe.clearStoreCallCount, equals(1));
      expect(calls, <String>['protocol']);

      wipeMessenger.dispose();
    });

    test('skips protocol-store wipe gracefully when no wiper is registered', () async {
      fakeCommPipe.clearStoreCallCount = 0;
      final SecureMessengerImpl wipeMessenger = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {}),
        keyManager: fakeKeyManager,
      );

      await wipeMessenger.wipeAllData();

      expect(fakeCommPipe.clearStoreCallCount, equals(1));

      wipeMessenger.dispose();
    });

    test('propagates CommPipe.clearStore failures and skips protocol wipe', () async {
      bool protocolCalled = false;
      fakeCommPipe.clearStoreError = StateError('store wipe failed');
      final SecureMessengerImpl wipeMessenger = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {}),
        keyManager: fakeKeyManager,
        wipeProtocolStore: () async {
          protocolCalled = true;
        },
      );

      await expectLater(wipeMessenger.wipeAllData(), throwsA(isA<StateError>()));
      expect(protocolCalled, isFalse);

      wipeMessenger.dispose();
    });

    test('propagates protocol-store wipe failures', () async {
      fakeCommPipe.clearStoreCallCount = 0;
      final SecureMessengerImpl wipeMessenger = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {}),
        keyManager: fakeKeyManager,
        wipeProtocolStore: () async {
          throw StateError('protocol wipe failed');
        },
      );

      await expectLater(wipeMessenger.wipeAllData(), throwsA(isA<StateError>()));
      expect(fakeCommPipe.clearStoreCallCount, equals(1));

      wipeMessenger.dispose();
    });
  });

  // B2 — pin every wipeAllData log line. The messenger log slot is
  // the only operator-visible signal that data wipe ran (or failed),
  // so a silent regression here would hide outages.
  group('wipeAllData _onLog assertions', () {
    test('happy path emits exactly one info "clearing event store + protocol store"', () async {
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];
      final SecureMessengerImpl m = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {}),
        keyManager: fakeKeyManager,
        wipeProtocolStore: () async {},
        onLog: (LogLevel l, String msg) => captured.add((level: l, message: msg)),
      );

      await m.wipeAllData();

      final Iterable<({LogLevel level, String message})> info = captured.where(
        (({LogLevel level, String message}) c) =>
            c.level == LogLevel.info && c.message.contains('SecureMessengerImpl.wipeAllData: clearing event store + protocol store'),
      );
      expect(info, hasLength(1));

      m.dispose();
    });

    test('no-wiper path emits warn "no protocol-store wiper registered"', () async {
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];
      final SecureMessengerImpl m = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {}),
        keyManager: fakeKeyManager,
        onLog: (LogLevel l, String msg) => captured.add((level: l, message: msg)),
      );

      await m.wipeAllData();

      final Iterable<({LogLevel level, String message})> warn = captured.where(
        (({LogLevel level, String message}) c) =>
            c.level == LogLevel.warn && c.message.contains('no protocol-store wiper registered, skipping'),
      );
      expect(warn, hasLength(1));

      m.dispose();
    });

    test('event-store failure path emits error "event store clear failed"', () async {
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];
      fakeCommPipe.clearStoreError = StateError('store wipe failed');
      final SecureMessengerImpl m = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {}),
        keyManager: fakeKeyManager,
        wipeProtocolStore: () async {},
        onLog: (LogLevel l, String msg) => captured.add((level: l, message: msg)),
      );

      await expectLater(m.wipeAllData(), throwsA(isA<StateError>()));

      final Iterable<({LogLevel level, String message})> err = captured.where(
        (({LogLevel level, String message}) c) => c.level == LogLevel.error && c.message.contains('event store clear failed'),
      );
      expect(err, hasLength(1));

      m.dispose();
    });

    test('protocol-store failure path emits error "protocol store clear failed"', () async {
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];
      final SecureMessengerImpl m = _buildMessenger(
        commPipe: fakeCommPipe,
        preKeys: CryptoPreKeyAdapter(keyManager: fakeKeyManager, uploadPreKeys: (PreKeyBatchPayload _) async {}),
        keyManager: fakeKeyManager,
        wipeProtocolStore: () async {
          throw StateError('protocol wipe failed');
        },
        onLog: (LogLevel l, String msg) => captured.add((level: l, message: msg)),
      );

      await expectLater(m.wipeAllData(), throwsA(isA<StateError>()));

      final Iterable<({LogLevel level, String message})> err = captured.where(
        (({LogLevel level, String message}) c) => c.level == LogLevel.error && c.message.contains('protocol store clear failed'),
      );
      expect(err, hasLength(1));

      m.dispose();
    });
  });

  group('send() — SendOptions propagation', () {
    test('1 — Priority.low is forwarded to CommPipe', () async {
      await messenger.send(
        type: TestEventTypes.chatTyping,
        payload: const <String, dynamic>{},
        recipients: const <String>['reg-1'],
        options: const SendOptions(priority: Priority.low),
      );

      expect(fakeCommPipe.lastSendOptions?.priority, equals(Priority.low));
    });

    test('2 — default options (Priority.normal) are used when options is omitted', () async {
      await messenger.send(type: TestEventTypes.directMessage, payload: const <String, dynamic>{}, recipients: const <String>['reg-1']);

      expect(fakeCommPipe.lastSendOptions?.priority, equals(Priority.normal));
    });
  });

  group('drainPending (PRD-125 §9.2.2)', () {
    test('T5-h: delegates to CommPipe.drainPending and returns the emitted count', () async {
      fakeCommPipe.drainPendingResult = 3;

      final int count = await messenger.drainPending();

      expect(count, 3);
      expect(fakeCommPipe.drainPendingCallCount, 1);
    });

    test('T5-h: forwards the caller-supplied timeout unchanged', () async {
      const Duration timeout = Duration(milliseconds: 750);
      await messenger.drainPending(timeout: timeout);
      expect(fakeCommPipe.lastDrainPendingTimeout, timeout);
    });

    test('T5-h: default timeout matches the SecureMessenger contract (5 s)', () async {
      await messenger.drainPending();
      expect(fakeCommPipe.lastDrainPendingTimeout, const Duration(seconds: 5));
    });
  });

  group('quiesceForSuspend / resumeFromSuspend key-store', () {
    test('quiesceForSuspend reflects a live SignalKeyDatabase in the outcome', () async {
      final String path = '${Directory.systemTemp.path}/ssm_key_quiesce_${DateTime.now().microsecondsSinceEpoch}.db';
      final SignalKeyDatabase keyDb = await SignalKeyDatabase.open(path);
      addTearDown(() async {
        await keyDb.close();
        final File f = File(path);
        if (f.existsSync()) {
          f.deleteSync();
        }
      });
      await keyDb.configureAutoReclaim(enabled: true);
      expect(await keyDb.debugReadWalAutocheckpoint(), SignalKeyOpenFactory.foregroundAutoCheckpointPages);

      final SecureMessengerSuspendOutcome outcome = await messenger.quiesceForSuspend();
      expect(outcome.pipe.checkpointed, isTrue);
      expect(outcome.keyDbDrained, isTrue);
      expect(outcome.keyDbCheckpointed, isTrue);
      expect(await keyDb.debugReadWalAutocheckpoint(), 0);
    });

    test('resumeFromSuspend re-enables key-store reclaim and the pipe', () async {
      final String path = '${Directory.systemTemp.path}/ssm_key_resume_${DateTime.now().microsecondsSinceEpoch}.db';
      final SignalKeyDatabase keyDb = await SignalKeyDatabase.open(path);
      addTearDown(() async {
        await keyDb.close();
        final File f = File(path);
        if (f.existsSync()) {
          f.deleteSync();
        }
      });
      await messenger.quiesceForSuspend();
      expect(await keyDb.debugReadWalAutocheckpoint(), 0);

      await messenger.resumeFromSuspend();
      expect(fakeCommPipe.resumeFromSuspendCallCount, 1);
      expect(await keyDb.debugReadWalAutocheckpoint(), SignalKeyOpenFactory.foregroundAutoCheckpointPages);
    });
  });
}
