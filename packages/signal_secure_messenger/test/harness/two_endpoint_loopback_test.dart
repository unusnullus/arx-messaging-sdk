import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:comm_pipe/comm_pipe.dart';
// ignore: depend_on_referenced_packages
import 'package:fixnum/fixnum.dart';
// ignore: depend_on_referenced_packages
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySenderKeyStore, SignalProtocolStore;
import 'package:signal_crypto/signal_crypto.dart' show SkdmService, kSignalDeviceId;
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
  Future<void> rebuild() => reconnect();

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
    required this.senderKeyStore,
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

  /// The same Sender-Key store the messenger's codec uses — exposed so a test can
  /// build this device's own group key (the app's `GroupSenderKeyService` does this
  /// before a group send; the bare messenger has no equivalent hook).
  final InMemorySenderKeyStore senderKeyStore;

  /// Builds this device's Sender Key for [groupId] so it can `sendGroupMessage`,
  /// mirroring `SignalCodec.buildGroupDistributionMessage` (same `SenderKeyName`
  /// as `SignalAddressParser`: address + `kSignalDeviceId`). Returns the SKDM
  /// bytes so a peer can [processGroupKey] them.
  Future<Uint8List> buildGroupKey(String groupId) => SkdmService(
    senderKeyStore: senderKeyStore,
  ).createDistributionMessage(SenderKeyName(groupId, SignalProtocolAddress(addr, kSignalDeviceId)));

  /// Processes a peer's SKDM ([skdm], built by their [buildGroupKey]) into this
  /// device's store, so this device can now decrypt that [senderAddr]'s group
  /// messages — what the D1 nack loop drives on the receiver after a re-exchange.
  Future<void> processGroupKey(String groupId, String senderAddr, Uint8List skdm) => SkdmService(
    senderKeyStore: senderKeyStore,
  ).processDistributionMessage(SenderKeyName(groupId, SignalProtocolAddress(senderAddr, kSignalDeviceId)), skdm);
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
  directory[addr] = RemotePreKeyData(
    publicIdentityKey: base64Encode(identity.getPublicKey().serialize()),
    publicSignedPreKey: base64Encode(signedPreKeyPair.publicKey.serialize()),
    signedPreKeySignature: base64Encode(signedSig),
    signedPreKeyId: _spkId,
    publicOneTimePreKey: base64Encode(oneTimePreKeyPair.publicKey.serialize()),
    oneTimePreKeyId: _otpId,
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

  // PRD-154 — a real in-memory Sender-Key store so this endpoint can encode /
  // decode GROUP messages (the factory wires the group services when present).
  final InMemorySenderKeyStore senderKeyStore = InMemorySenderKeyStore();

  // PRD-261 IT-1 — the test's atomic committed marker, wired as wasContentCommitted.
  final Set<String> committedEventIds = <String>{};

  final SecureMessenger messenger = await SecureMessengerFactory.create(
    appEventTypeRegistry: kTestEventTypeRegistry,
    inboundTransport: inbound,
    outboundTransport: LoopbackOutbound(bus, addr),
    eventStore: eventStore,
    protocolStore: protocolStore,
    senderKeyStore: senderKeyStore,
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
    senderKeyStore: senderKeyStore,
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

    test(
      'a group message B cannot decrypt is QUARANTINED with its groupId — never delivered, never retried to death (PRD-241 IT-0/IT-3)',
      () async {
        const String groupId = 'group-xyz';

        // Alice builds her own Sender Key (the app's GroupSenderKeyService does this
        // before a group send; the bare messenger has no hook), then group-encrypts
        // (real Sender-Key crypto) and fans out to Bob. Bob has never processed
        // Alice's SKDM → his decodeGroup cannot decrypt it. This is the exact prod
        // loss shape: a group ciphertext with no usable key on the receiver.
        await alice.buildGroupKey(groupId);
        await alice.messenger.sendGroupMessage(
          type: TestEventTypes.directMessage,
          payload: <String, dynamic>{'text': 'secret group msg', 'message_id': 'g1'},
          groupId: groupId,
          selfId: 'alice',
          recipients: <String>['bob'],
        );
        await alice.messenger.flush();

        // The IT-0/IT-3 chain (real signal_crypto → SignalEventCodec → CommPipe) must
        // route it to quarantine carrying the cleartext groupId — not deliver garbage
        // and not silently retry it forever (the pre-fix behaviour that lost it).
        await _waitUntil(() => bob.quarantined.isNotEmpty);
        // Give any (wrong) delivery or retry-then-deliver a chance to surface.
        await Future<void>.delayed(const Duration(milliseconds: 250));

        expect(bob.received, isEmpty, reason: 'an undecryptable group message must never be dispatched as if decoded');
        expect(bob.quarantined, hasLength(1), reason: 'exactly one quarantine — not retried to death, not dropped');
        expect(
          bob.quarantined.single.groupId,
          groupId,
          reason: 'the cleartext groupId must reach the app so it can place a group placeholder + send a group_key_nack',
        );
      },
    );

    test('a re-distributed SKDM restores group decryption after a quarantine (PRD-241 §4.0 — key resync, real crypto)', () async {
      const String groupId = 'group-resync';

      // BREAK — Alice builds her key and sends a group message, but Bob has not
      // processed her SKDM yet → the first message quarantines (no usable key).
      final Uint8List aliceSkdm = await alice.buildGroupKey(groupId);
      await alice.messenger.sendGroupMessage(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'before-resync', 'message_id': 'g1'},
        groupId: groupId,
        selfId: 'alice',
        recipients: <String>['bob'],
      );
      await alice.messenger.flush();
      await _waitUntil(() => bob.quarantined.isNotEmpty);
      expect(bob.received, isEmpty, reason: 'no key yet → the first group message is a hole');

      // RESYNC — Alice re-distributes her SKDM and Bob processes it (real crypto);
      // this is exactly what the D1 nack loop drives on the receiver after a nack.
      await bob.processGroupKey(groupId, 'alice', aliceSkdm);

      // HEALED — Alice's NEXT group message now decrypts on Bob and is delivered.
      await alice.messenger.sendGroupMessage(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'after-resync', 'message_id': 'g2'},
        groupId: groupId,
        selfId: 'alice',
        recipients: <String>['bob'],
      );
      await alice.messenger.flush();
      await _waitUntil(() => bob.received.isNotEmpty);

      expect(bob.received, hasLength(1), reason: 'after the SKDM re-exchange, group decryption is restored');
      expect(bob.received.single.payload['text'], 'after-resync');
      // The re-exchanged key is at a new iteration, so the message lost BEFORE the
      // resync stays behind-chain (recovered only by Layer-B, not by the key resync).
      expect(bob.received.single.payload['message_id'], 'g2');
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

    // PRD-261 IT-0/IT-1 — end-to-end with the REAL ratchet: a requeued group
    // message re-decodes to a genuine libsignal DuplicateMessageException, and
    // the eventId-keyed committed discriminator decides hole vs benign replay.
    test('IT-1 (real crypto): a requeued NEVER-committed group message → DuplicateMessageException → promoted to a group hole', () async {
      const String groupId = 'group-requeue-hole';
      // Commit-ledger endpoints: a durable row is kept `processing` until
      // confirmed, so a restart's requeueInFlight re-decodes it.
      final Endpoint carol = await buildEndpoint(
        addr: 'carol',
        bus: bus,
        directory: directory,
        tmp: tmp,
        awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage,
      );
      final Endpoint dave = await buildEndpoint(
        addr: 'dave',
        bus: bus,
        directory: directory,
        tmp: tmp,
        awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage,
      );
      await carol.messenger.start();
      await dave.messenger.start();
      final StreamSubscription<Envelope> daveSub = dave.messenger.on(EventChannel.message).listen(dave.received.add);

      // Dave holds Carol's Sender Key; her first group message decrypts and is
      // delivered (the ratchet advances) — but Dave never confirms the durable
      // commit (a crash in the dispatch→commit window, D4).
      final Uint8List carolSkdm = await carol.buildGroupKey(groupId);
      await dave.processGroupKey(groupId, 'carol', carolSkdm);
      await carol.messenger.sendGroupMessage(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'g1', 'message_id': 'g1'},
        groupId: groupId,
        selfId: 'carol',
        recipients: <String>['dave'],
      );
      await carol.messenger.flush();
      await _waitUntil(() => dave.received.isNotEmpty);
      expect(dave.received.single.payload['text'], 'g1', reason: 'the first delivery decodes fine and advances the ratchet');
      expect(dave.quarantined, isEmpty, reason: 'a healthy first delivery is not a hole');

      // Crash + restart: requeueInFlight re-queues the still-`processing` row
      // and processQueue re-decodes the SAME ciphertext against the SAME
      // (already-advanced) ratchet → a real DuplicateMessageException.
      dave.messenger.stop();
      await dave.messenger.start();

      // The atomic committed marker is empty (Dave never committed the content) →
      // wasContentCommitted is false → IT-1 promotes the duplicate to a visible
      // group hole rather than the pre-fix silent drop.
      await _waitUntil(() => dave.quarantined.isNotEmpty);
      expect(dave.quarantined, hasLength(1), reason: 'a never-committed requeue-duplicate is a hole, surfaced as a placeholder');
      expect(dave.quarantined.single.groupId, groupId, reason: 'the cleartext group id routes the placeholder + group_key_nack');

      await daveSub.cancel();
      carol.messenger.dispose();
      dave.messenger.dispose();
      carol.inbound.dispose();
      dave.inbound.dispose();
    });

    test('IT-1 (real crypto, RIGHT WINDOW): a committed message re-decoded before the comm_pipe ledger write stays benign', () async {
      const String groupId = 'group-requeue-committed';
      final Endpoint erin = await buildEndpoint(
        addr: 'erin',
        bus: bus,
        directory: directory,
        tmp: tmp,
        awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage,
      );
      final Endpoint frank = await buildEndpoint(
        addr: 'frank',
        bus: bus,
        directory: directory,
        tmp: tmp,
        awaitInboundCommit: (EventType t) => t == TestEventTypes.directMessage,
      );
      await erin.messenger.start();
      await frank.messenger.start();
      final StreamSubscription<Envelope> frankSub = frank.messenger.on(EventChannel.message).listen(frank.received.add);

      final Uint8List erinSkdm = await erin.buildGroupKey(groupId);
      await frank.processGroupKey(groupId, 'erin', erinSkdm);
      await erin.messenger.sendGroupMessage(
        type: TestEventTypes.directMessage,
        payload: <String, dynamic>{'text': 'h1', 'message_id': 'h1'},
        groupId: groupId,
        selfId: 'erin',
        recipients: <String>['frank'],
      );
      await erin.messenger.flush();
      await _waitUntil(() => frank.received.isNotEmpty);
      final String committedEventId = frank.received.single.id;

      // THE RIGHT WINDOW: content committed ATOMICALLY (the marker keyed by the
      // wire eventId is set) but the comm_pipe dedup ledger was NOT yet written
      // (recordProcessed never ran — the crash between content-commit and
      // confirmCommitted). requeueInFlight still re-decodes → a real
      // DuplicateMessageException, but the ATOMIC marker says committed, so IT-1
      // must leave it benign (NO nack, NO deleteGroupSenderKey on the healthy
      // chain). Note: the comm_pipe ledger is deliberately left UNWRITTEN, which
      // is exactly the window the old wasRecordedProcessed check got wrong.
      frank.committedEventIds.add(committedEventId);

      frank.messenger.stop();
      await frank.messenger.start();

      // Give the re-decode a chance to (wrongly) quarantine the healthy chain.
      await Future<void>.delayed(const Duration(milliseconds: 400));
      expect(
        frank.quarantined,
        isEmpty,
        reason: 'a committed replay must NOT nack — the discriminator keeps G1 from deleting a healthy chain (the G2 revert cause)',
      );

      await frankSub.cancel();
      erin.messenger.dispose();
      frank.messenger.dispose();
      erin.inbound.dispose();
      frank.inbound.dispose();
    });
  });
}
