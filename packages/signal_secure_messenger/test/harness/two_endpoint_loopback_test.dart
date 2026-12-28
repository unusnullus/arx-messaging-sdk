import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:comm_pipe/comm_pipe.dart';
// ignore: depend_on_referenced_packages
import 'package:fixnum/fixnum.dart';
// ignore: depend_on_referenced_packages
import 'package:signal_crypto/signal_types.dart';
import 'package:signal_crypto/signal_crypto_messaging.dart' show GroupMessageFrame;
import 'package:signal_crypto/testing.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

import '../fixtures/test_event_types.dart';

/// PRD-235 load-test · Layer A (crypto integration) — a DETERMINISTIC, in-process,
/// NO-SERVER harness that wires two REAL `SecureMessenger`s (real Signal crypto,
/// real CommPipe) together through an in-memory [LoopbackBus] that plays the
/// server's fan-out role. This is the cross-layer seam nothing else covers:
/// transport ↔ pipe ↔ codec ↔ pipe ↔ dispatch, end-to-end, with a fault knob.
///
/// This first slice is the walking skeleton (send A→B, no loss); desync→heal and
/// the Layer-B nack loop build on the same two endpoints.

// ── Loopback transport (in-memory "server") ─────────────────────────────────

class LoopbackInbound implements InboundTransport {
  final StreamController<RawInboundEvent> _events = StreamController<RawInboundEvent>.broadcast();
  final StreamController<InboundTransportConnectionState> _conn = StreamController<InboundTransportConnectionState>.broadcast();
  bool _connected = false;

  @override
  Stream<RawInboundEvent> get events => _events.stream;

  @override
  Stream<void> get liveness => const Stream<void>.empty();

  @override
  Future<void> connect() async {
    _connected = true;
    if (!_conn.isClosed) _conn.add(InboundTransportConnectionState.connected);
  }

  @override
  Future<void> disconnect() async => _connected = false;

  @override
  Future<void> reconnect() async {
    await disconnect();
    await connect();
  }

  /// PRD-253 — no separate client to discard in a loopback; reconnect is equivalent.
  @override
  Future<void> rebuild({bool keepBackoff = false}) => reconnect();

  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) async {}

  @override
  Future<void> confirmAccepted(RawInboundEvent event) async {}

  @override
  bool get isConnected => _connected;

  @override
  Stream<InboundTransportConnectionState> get connectionEvents => _conn.stream;

  void feed(RawInboundEvent event) {
    if (!_events.isClosed) _events.add(event);
  }

  void dispose() {
    _events.close();
    _conn.close();
  }
}

class LoopbackOutbound implements OutboundTransport {
  LoopbackOutbound(this._bus, this._selfAddr);
  final LoopbackBus _bus;
  final String _selfAddr;

  @override
  Future<BatchResult> sendBatch(List<OutboundEnvelope> events) async {
    _bus.deliver(fromAddr: _selfAddr, envelopes: events);
    return BatchResult(
      serverTimestamp: DateTime.now().millisecondsSinceEpoch,
      recipientResults: events.map((OutboundEnvelope e) => RecipientResult(recipientAddr: e.recipientAddr, isOnline: true)).toList(),
      success: true,
    );
  }
}

/// The in-memory bus: routes each endpoint's outbound batch into the recipient's
/// inbound stream (the server's fan-out, minus the network). [drop] is the fault
/// knob (return true to simulate a lost frame on the wire).
class LoopbackBus {
  final Map<String, LoopbackInbound> _inbound = <String, LoopbackInbound>{};

  /// Fault knob: return true to simulate a lost frame on the wire.
  bool Function(String fromAddr, OutboundEnvelope envelope) drop = (_, _) => false;

  /// Fault knob: deliver every frame twice (the server redelivered) — the pipe
  /// must dedup it to a single delivery.
  bool duplicateAll = false;

  void register(String addr, LoopbackInbound inbound) => _inbound[addr] = inbound;

  void deliver({required String fromAddr, required List<OutboundEnvelope> envelopes}) {
    for (final OutboundEnvelope e in envelopes) {
      if (drop(fromAddr, e)) continue;
      final LoopbackInbound? target = _inbound[e.recipientAddr];
      if (target == null) continue;
      final RawInboundEvent raw = RawInboundEvent(
        id: e.eventId,
        name: e.type,
        data: e.encodedPayload,
        senderAddr: fromAddr,
        timestamp: e.timestamp,
        seqno: e.seqno,
      );
      target.feed(raw);
      if (duplicateAll) target.feed(raw);
    }
  }
}

class _RealClock implements Clock {
  const _RealClock();
  @override
  Future<DateTime> now() async => DateTime.now();
}

// ── Endpoint (a full real-crypto messenger over the loopback) ────────────────

class Endpoint {
  Endpoint({
    required this.addr,
    required this.messenger,
    required this.inbound,
    required this.eventStore,
    required this.quarantined,
    required this.committedEventIds,
  });
  final String addr;
  final SecureMessenger messenger;
  final LoopbackInbound inbound;
  final EventStore eventStore;
  final List<Envelope> received = <Envelope>[];

  /// PRD-261 IT-1 — the test's ATOMIC committed marker: wire eventIds whose
  /// content was durably committed. `buildEndpoint` wires this set as the
  /// messenger's `wasContentCommitted`, so a test can model "content committed
  /// atomically" (add the id) vs "never committed" (leave it out) independently
  /// of the comm_pipe dedup ledger — exercising the crash window the marker closes.
  final Set<String> committedEventIds;

  /// PRD-241 IT-0 — decrypt-quarantines surfaced by the pipe (captured via the
  /// `onQuarantined` config hook), so a group hole can be asserted end-to-end.
  final List<QuarantinedInboundEvent> quarantined;
}

const int _spkId = 22;
const int _otpId = 31337;

Future<Endpoint> buildEndpoint({
  required String addr,
  required LoopbackBus bus,
  required Map<String, RemotePreKeyData> directory,
  required Directory tmp,
  // PRD-261 IT-1 — when non-null, the commit-ledger is on for these event types:
  // a durable content row is kept `processing` until confirmed, so a restart's
  // requeueInFlight re-decodes it (the requeue-duplicate path). The atomic
  // committed discriminator is the injected wasContentCommitted (wired by
  // buildEndpoint from the per-endpoint committedEventIds set).
  bool Function(EventType)? awaitInboundCommit,
}) async {
  // Real Signal identity + prekeys in an in-memory protocol store.
  final IdentityKeyPair identity = generateIdentityKeyPair();
  final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
    identityKeyPair: identity,
    localAddressId: generateRegistrationId(false),
  );
  final ECKeyPair signedPreKeyPair = Curve.generateKeyPair();
  final Uint8List signedSig = Curve.calculateSignature(identity.getPrivateKey(), signedPreKeyPair.publicKey.serialize());
  final ECKeyPair oneTimePreKeyPair = Curve.generateKeyPair();
  await protocolStore.storeSignedPreKey(
    _spkId,
    SignedPreKeyRecord(_spkId, Int64(DateTime.now().millisecondsSinceEpoch), signedPreKeyPair, signedSig),
  );
  await protocolStore.storePreKey(_otpId, PreKeyRecord(_otpId, oneTimePreKeyPair));

  // Publish THIS endpoint's public bundle to the shared directory (the in-memory
  // "prekey server" the peer's fetchPreKeys reads from — no network X3DH).
  final SignalKyberPreKey kyber = await publishKyberPreKey(protocolStore);
  directory[addr] = RemotePreKeyData(
    publicIdentityKey: base64Encode(identity.getPublicKey().serialize()),
    publicSignedPreKey: base64Encode(signedPreKeyPair.publicKey.serialize()),
    signedPreKeySignature: base64Encode(signedSig),
    signedPreKeyId: _spkId,
    publicOneTimePreKey: base64Encode(oneTimePreKeyPair.publicKey.serialize()),
    oneTimePreKeyId: _otpId,
    kyberPreKeyId: kyber.id,
    publicKyberPreKey: base64Encode(kyber.publicKey),
    kyberPreKeySignature: base64Encode(kyber.signature),
  );

  final LoopbackInbound inbound = LoopbackInbound();
  bus.register(addr, inbound);

  final EventStore eventStore = await EventStoreSqlite.open(
    dbPath: '${tmp.path}/$addr-events.db',
    clock: const _RealClock(),
    registry: kTestEventTypeRegistry,
  );

  // PRD-241 IT-0 — capture decrypt-quarantines so a group hole is observable.
  final List<QuarantinedInboundEvent> quarantined = <QuarantinedInboundEvent>[];

  // PRD-261 IT-1 — the test's atomic committed marker, wired as wasContentCommitted.
  final Set<String> committedEventIds = <String>{};

  final SecureMessenger messenger = await SecureMessengerFactory.create(
    appEventTypeRegistry: kTestEventTypeRegistry,
    inboundTransport: inbound,
    outboundTransport: LoopbackOutbound(bus, addr),
    eventStore: eventStore,
    protocolStore: protocolStore,
    fetchPreKeys: (String peer) async => directory[peer] ?? (throw StateError('no prekey bundle for $peer')),
    uploadPreKeys: (PreKeyBatchPayload _) async {},
    config: SecureMessengerConfig(
      onQuarantined: quarantined.add,
      awaitInboundCommit: awaitInboundCommit,
      wasContentCommitted: (String eventId) async => committedEventIds.contains(eventId),
    ),
  );

  return Endpoint(
    addr: addr,
    messenger: messenger,
    inbound: inbound,
    eventStore: eventStore,
    quarantined: quarantined,
    committedEventIds: committedEventIds,
  );
}

Future<void> _waitUntil(bool Function() cond, {Duration timeout = const Duration(seconds: 6)}) async {
  final DateTime deadline = DateTime.now().add(timeout);
  while (DateTime.now().isBefore(deadline)) {
    if (cond()) return;
    await Future<void>.delayed(const Duration(milliseconds: 25));
  }
}

void main() {
  setUpAll(ensureSignalRustLoaded);
  group('Two-endpoint loopback (PRD-235 Layer A · crypto integration)', () {
    late Directory tmp;
    late LoopbackBus bus;
    late Map<String, RemotePreKeyData> directory;
    late Endpoint alice;
    late Endpoint bob;
    StreamSubscription<Envelope>? aliceSub;
    StreamSubscription<Envelope>? bobSub;

    setUp(() async {
      tmp = Directory.systemTemp.createTempSync('ssm-loopback');
      bus = LoopbackBus();
      directory = <String, RemotePreKeyData>{};
      alice = await buildEndpoint(addr: 'alice', bus: bus, directory: directory, tmp: tmp);
      bob = await buildEndpoint(addr: 'bob', bus: bus, directory: directory, tmp: tmp);
      await alice.messenger.start();
      await bob.messenger.start();
      aliceSub = alice.messenger.on(EventChannel.message).listen(alice.received.add);
      bobSub = bob.messenger.on(EventChannel.message).listen(bob.received.add);
    });

    tearDown(() async {
      await aliceSub?.cancel();
      await bobSub?.cancel();
      alice.messenger.dispose();
      bob.messenger.dispose();
      alice.inbound.dispose();
      bob.inbound.dispose();
      try {
        tmp.deleteSync(recursive: true);
      } catch (_) {}
    });

    test('a stop before a start got through the store: it stays stopped, and the next start receives and sends', () async {
      for (final Endpoint end in <Endpoint>[alice, bob]) {
        end.messenger.stop();
        // A pass still under way would do what the start waits for here.
        await pumpEventQueue();
        final Future<void> starting = end.messenger.start();
        end.messenger.stop();
        await starting;
        await pumpEventQueue();
        expect((end.inbound.isConnected, end.messenger.connectionState), (false, CommPipeConnectionState.disconnected));
        await end.messenger.start();
        expect(end.messenger.connectionState, CommPipeConnectionState.connected);
      }
      for (final (Endpoint from, Endpoint to) in <(Endpoint, Endpoint)>[(alice, bob), (bob, alice)]) {
        await from.messenger.send(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'hello', 'message_id': 'from-${from.addr}'},
          recipients: <String>[to.addr],
        );
        await from.messenger.flush();
        await _waitUntil(() => to.received.isNotEmpty);
        expect(to.received.map((Envelope e) => e.payload['text']), <String>['hello']);
      }
    });

    test('a 1:1 message travels A→B end-to-end (real crypto) and is delivered exactly once', () async {
      await alice.messenger.send(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'hello', 'message_id': 'm1'},
        recipients: <String>['bob'],
      );
      await alice.messenger.flush();

      await _waitUntil(() => bob.received.isNotEmpty);

      expect(bob.received, hasLength(1), reason: 'message lost or duplicated across the full transport↔pipe↔codec path');
      expect(bob.received.single.payload['text'], equals('hello'));
    });

    test('a bidirectional burst is delivered exactly once each way (real ratchet, both directions)', () async {
      const int n = 40;
      for (int i = 0; i < n; i++) {
        await alice.messenger.send(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'a$i', 'message_id': 'a$i'},
          recipients: <String>['bob'],
        );
        await bob.messenger.send(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'b$i', 'message_id': 'b$i'},
          recipients: <String>['alice'],
        );
      }
      await alice.messenger.flush();
      await bob.messenger.flush();

      await _waitUntil(() => bob.received.length >= n && alice.received.length >= n);

      // Exactly-once each way; no loss, no duplicate, correct plaintext set.
      expect(bob.received.map((Envelope e) => e.payload['text']).toSet(), equals(<String>{for (int i = 0; i < n; i++) 'a$i'}));
      expect(alice.received.map((Envelope e) => e.payload['text']).toSet(), equals(<String>{for (int i = 0; i < n; i++) 'b$i'}));
      expect(bob.received, hasLength(n));
      expect(alice.received, hasLength(n));
    });

    test('a retired Sender-Key group frame is QUARANTINED with its groupId — never delivered, never retried to death (AM-1809)', () async {
      const String groupId = 'group-xyz';

      // Sender Keys are gone: nothing can produce such a frame any more, so the
      // test plays an older client by feeding a framed blob (cleartext groupId in
      // front of opaque ciphertext) straight into Bob's inbound transport, once
      // with the `sk` encryption_type and once with only the 0xE2 frame byte.
      final String inner = base64Encode(GroupMessageFrame(groupId: groupId, ciphertext: Uint8List.fromList(<int>[9, 8, 7, 6])).toBytes());
      // directMessage is a b64encode type: the wire data is base64(utf8(inner)).
      final String blob = base64Encode(utf8.encode(inner));
      bob.inbound.feed(
        RawInboundEvent(
          id: 'sk-1',
          name: TestEventTypes.directMessage.wireValue,
          data: blob,
          senderAddr: 'alice',
          timestamp: 1,
          encryptionType: 'sk',
        ),
      );
      bob.inbound.feed(
        RawInboundEvent(id: 'sk-2', name: TestEventTypes.directMessage.wireValue, data: blob, senderAddr: 'alice', timestamp: 2),
      );

      await _waitUntil(() => bob.quarantined.length >= 2);
      // Give any (wrong) delivery or retry-then-deliver a chance to surface.
      await Future<void>.delayed(const Duration(milliseconds: 250));

      expect(bob.received, isEmpty, reason: 'an undecryptable group message must never be dispatched as if decoded');
      expect(bob.quarantined, hasLength(2), reason: 'exactly one quarantine per frame — not retried to death, not dropped');
      for (final QuarantinedInboundEvent event in bob.quarantined) {
        expect(
          event.groupId,
          groupId,
          reason: 'the cleartext groupId must reach the app so it can place a group placeholder and record a content nack',
        );
      }
    });

    test('a server redelivery of every frame is deduped to a single delivery', () async {
      bus.duplicateAll = true; // the bus feeds each frame to the recipient twice
      const int n = 15;
      for (int i = 0; i < n; i++) {
        await alice.messenger.send(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'd$i', 'message_id': 'd$i'},
          recipients: <String>['bob'],
        );
      }
      await alice.messenger.flush();

      await _waitUntil(() => bob.received.length >= n);
      // Give any duplicate a chance to (wrongly) arrive before asserting.
      await Future<void>.delayed(const Duration(milliseconds: 300));

      expect(bob.received, hasLength(n), reason: 'a redelivered frame was delivered twice — dedup broken');
      expect(bob.received.map((Envelope e) => e.payload['text']).toSet(), equals(<String>{for (int i = 0; i < n; i++) 'd$i'}));
    });
  });
}
