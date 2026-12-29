# CommPipe — Developer Guide

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Core Concepts](#core-concepts)
   - [Envelope](#envelope)
   - [EventType & EventChannel](#eventtype--eventchannel)
   - [EventStatus & SendTicket](#eventstatus--sendticket)
   - [EventCodec & CodecRegistry](#eventcodec--codecregistry)
4. [Outbound Pipeline](#outbound-pipeline)
   - [OutboundPipe](#outboundpipe)
   - [Batcher](#batcher)
   - [OutboundTransport](#outboundtransport)
   - [SendOptions & Priority](#sendoptions--priority)
5. [Inbound Pipeline](#inbound-pipeline)
   - [InboundPipe](#inboundpipe)
   - [Checked Queue Settlement](#checked-queue-settlement)
   - [Receive Context Binding](#receive-context-binding)
   - [DedupTracker](#deduptracker)
   - [Dispatcher](#dispatcher)
   - [InboundTransport](#inboundtransport)
   - [Batch Inbound Support](#batch-inbound-support)
6. [Status Tracking](#status-tracking)
7. [Persistence — EventStore](#persistence--eventstore)
   - [EventStore Interface](#eventstore-interface)
   - [EventStoreSqlite Implementation](#eventstoresqlite-implementation)
   - [Schema & Migrations](#schema--migrations)
8. [Built-in Transports](#built-in-transports)
   - [PusherProtocolInboundTransport](#pusherprotocolinboundtransport)
   - [HttpBatchOutboundTransport](#httpbatchoutboundtransport)
9. [Dependency Injection (CommPipeDI)](#dependency-injection-commpipedi)
10. [Configuration Reference](#configuration-reference)
11. [Usage Examples](#usage-examples)
    - [Minimal Setup (Tests)](#minimal-setup-tests)
    - [Production Setup with DI](#production-setup-with-di)
    - [Sending Events](#sending-events)
    - [Subscribing to Inbound Events](#subscribing-to-inbound-events)
    - [Tracking Delivery Status](#tracking-delivery-status)
    - [Registering Custom Codecs](#registering-custom-codecs)
    - [Connection Management](#connection-management)
12. [Lifecycle Management](#lifecycle-management)
13. [Logging](#logging)
14. [Token Registration Utility](#token-registration-utility)
15. [Package Exports](#package-exports)

---

## Overview

`comm_pipe` is a self-contained Dart package that provides a unified communication pipeline for a messaging application. It manages the complete lifecycle of both outbound events (enqueue → encode → batch → send → track) and inbound events (receive → dedup → store → decode → dispatch).

The package is designed around three principles:

- **Transport agnosticism** — the core pipeline doesn't know about Pusher, HTTP, or any specific protocol. Transport implementations are injected through abstract interfaces.
- **Codec pluggability** — payload encoding/decoding (Signal Protocol encryption, gzip compression, base64) is abstracted behind the `EventCodec` interface and resolved per event type through a `CodecRegistry`.
- **Persistent reliability** — every event passes through an `EventStore` (backed by SQLite) so that in-flight events survive app restarts and network interruptions.

### Package Structure

```
packages/comm_pipe/
├── lib/
│   ├── comm_pipe.dart              # barrel file (all public exports)
│   └── src/
│       ├── comm_pipe.dart          # CommPipe facade class
│       ├── codec/                  # EventCodec, CodecRegistry, PassthroughCodec
│       ├── di/                     # CommPipeDI (GetIt registration)
│       ├── inbound/                # InboundPipe, Dispatcher, DedupTracker
│       ├── logging/                # CommPipeLogLevel enum
│       ├── outbound/               # OutboundPipe, Batcher, SendOptions
│       ├── status/                 # StatusTracker
│       ├── store/                  # EventStore interface + SQLite implementation
│       ├── time/                   # Clock abstraction
│       ├── transport/              # Transport interfaces + built-in implementations
│       ├── types/                  # Envelope, EventType, EventChannel, EventStatus, SendTicket
│       └── utils/                  # WalletRegistrationUtil
├── test/                           # unit & integration tests
├── tools/                          # CLI utilities for manual send/receive testing
└── doc/                            # this documentation
```

---

## Architecture

### High-Level Data Flow

```
┌─────────────────────────────────────────────────────────────────────┐
│                          CommPipe (facade)                          │
├──────────────────────────────┬──────────────────────────────────────┤
│        OUTBOUND PATH         │          INBOUND PATH               │
│                              │                                      │
│  send(type, payload, recip.) │  InboundTransport.events (realtime) │
│         │                    │         │                            │
│         ▼                    │         ▼                            │
│  CodecRegistry.resolve()     │  DedupTracker.isDuplicate()         │
│  codec.encode(payload)       │         │                            │
│         │                    │         ▼                            │
│         ▼                    │  EventStore.storeInbound()           │
│  EventStore.enqueue()        │         │                            │
│         │                    │         ▼                            │
│         ▼                    │  processQueue() [periodic timer]     │
│  StatusTracker.trackRecipient()│  ├── EventStore.getPendingInbound()│
│  returns Map<recipient,Ticket> │  ├── markProcessing()              │
│         │                    │    ├── sendAck() [unawaited]         │
│         ▼                    │    ├── codec.decode()                │
│  Batcher.buildBatch()        │    ├── Dispatcher.dispatch()         │
│  [periodic timer]            │    └── markProcessed()               │
│         │                    │         │                            │
│         ▼                    │         ▼                            │
│  OutboundTransport.sendBatch │  subscriber Stream<Envelope>        │
│         │                    │                                      │
│         ▼                    │                                      │
│  StatusTracker.advance()     │                                      │
│  EventStore.updateStatus()   │                                      │
└──────────────────────────────┴──────────────────────────────────────┘
```

### Component Dependency Graph

```
CommPipe
├── CommPipeConfig
├── CodecRegistry ← EventCodec implementations
├── StatusTracker ← SendTicket instances
├── OutboundPipe
│   ├── EventStore
│   ├── OutboundTransport
│   ├── CodecRegistry
│   ├── StatusTracker
│   ├── Batcher ← EventStore, BatchConfig
│   └── Clock
├── InboundPipe
│   ├── InboundTransport
│   ├── EventStore
│   ├── CodecRegistry
│   ├── Dispatcher
│   ├── OutboundPipe (for ACK sending)
│   └── DedupTracker ← EventStore
└── Dispatcher
```

---

## Core Concepts

### Envelope

`Envelope` is the universal wrapper for a decoded communication event. Both inbound and outbound paths produce envelopes that are consumed by application code.

```dart
class Envelope {
  final String id;              // unique event ID (UUIDv7 for outbound)
  final EventType type;         // the kind of event (textMessage, callOffer, etc.)
  final Map<String, dynamic> payload;  // decoded/plaintext payload
  final String? sender;         // registration ID of the sender (inbound only)
  final List<String> recipients; // intended recipients (outbound only)
  final int timestamp;          // milliseconds since epoch
  final Map<String, dynamic> metadata; // transport-level metadata
}
```

The pipe never inspects the `payload` contents — all domain interpretation is delegated to subscribers.

### EventType & EventChannel

Every event has a **type** that belongs to exactly one **channel**:

| Channel    | Event Types |
|------------|-------------|
| `message`  | `textMessage`, `directMessage`, `locationMessage`, `contactMessage`, `fileMetadata`, `reactionMessage`, `chatSettings`, `chatEvent` |
| `call`     | `callOffer`, `callAccept`, `callReject`, `callHangup`, `callCandidate`, `callRenegotiate` |
| `presence` | `userOnline`, `userOffline`, `chatTyping`, `contacts`, `onlineContacts` |
| `system`   | `messageAck`, `messageSeen`, `messageDelete`, `chatDeleted`, `userDeleted`, `restoreAck`, `lowPrekeysCount` |

`EventType` is a class (not a Dart enum) to allow future extensibility for app-defined types. Each type carries a `wireValue` string used for serialization:

```dart
EventType.textMessage.wireValue    // => 'text_message'
EventType.callOffer.wireValue      // => 'call_offer'
```

Lookup from wire value:

```dart
final type = EventType.fromWireValue('text_message');
// => EventType.textMessage (or null if unknown)
```

An event that is worth nothing a few seconds later, like "is typing", can be marked with `momentary: true`. It is then kept in
memory only and never written to the `EventStore`:

- **Sending**: the next request with room for it carries it, behind the stored events. It is sent at most once. Until then it waits, for
  10 seconds at most: only the newest of a type for each recipient, and never more than 2,000 in all. A message to the same recipient
  removes the one that waits.
- **The others**: no stored event is put off, refused or counted as tried because of it. It only goes along while the request stays under
  half of the size limit, and when the server finds such a request too large, the stored events go again at once without it.
- **Receiving**: it is acknowledged with the next request and handed over with the next pass, in its place among the stored events. At
  most 1,000 wait.
- **Order**: it carries the time at which `enqueue` was called, so an app can drop one that is older than the last message of the same
  sender. Two can still show after the message: one of the very same millisecond, and one to a later recipient of a group when the app
  calls `enqueue` for each recipient and the message is written meanwhile.
- **Ids**: every event has its own id. Don't supply the id of a momentary event for another one.
- **Losing it** has to be harmless: it is gone when it finds no room in time, when its request fails, when the pipe stops or is
  suspended, and when the process ends.

Such a type cannot be encrypted. All other types are stored as before.

### EventStatus & SendTicket

The outbound lifecycle of an event is tracked through these statuses:

```
queued → sending → sent → delivered
                       ↘ failed
                ↗ cancelled
```

| Status      | Meaning |
|-------------|---------|
| `queued`    | Persisted in the local queue, not yet picked up by the batcher |
| `encoding`  | Codec is encoding/encrypting the payload |
| `sending`   | Handed to the outbound transport; waiting for server confirmation |
| `sent`      | Server confirmed receipt (batch response success) |
| `delivered` | Recipient acknowledged decryption/delivery |
| `failed`    | Terminal failure after exhausting retries |
| `cancelled` | Cancelled by the caller before sending |

`CommPipe.send()` returns one `SendTicket` per recipient:

```dart
final tickets = await pipe.send(
  type: EventType.textMessage,
  payload: {'text': 'Hello'},
  recipients: ['recipientA', 'recipientB'],
);
final ticketA = tickets['recipientA']!;

// Check current status
print(ticketA.currentStatus); // EventStatus.queued

// Listen to status changes
ticketA.status.listen((status) => print('Now: $status'));

// Wait for a specific status
await ticketA.waitFor(EventStatus.sent, timeout: Duration(seconds: 5));

// Cancel (only works while queued)
bool cancelled = ticketA.cancel();
```

### EventCodec & CodecRegistry

`EventCodec` is the symmetric encode/decode contract:

```dart
abstract class EventCodec {
  Future<String> encode(
    Map<String, dynamic> payload, {
    required String recipientId,
    required EventType type,
  });

  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
  });
}
```

The `CodecRegistry` resolves the correct codec for a given event type:

1. If a per-send `override` codec is provided in `SendOptions`, use that.
2. Else if a type-specific codec was registered, use that.
3. Else use the `defaultCodec` from `CommPipeConfig`.
4. Else fall back to `PassthroughCodec` (JSON encode/decode).

```dart
// Register a codec for specific types
pipe.codecs.register(EventType.textMessage, signalCodec);
pipe.codecs.registerAll(
  [EventType.callOffer, EventType.callAccept],
  signalCodec,
);
```

---

## Outbound Pipeline

### OutboundPipe

`OutboundPipe` manages the outbound event lifecycle: **enqueue → encode → batch → send**.

**Enqueue flow:**

1. Resolve the codec for the event type.
2. Generate one UUIDv7 `groupId` (time-ordered) for the send call.
3. For each recipient:
   - generate a unique recipient `eventId`;
   - create a `SendTicket` in the `StatusTracker`;
   - encode the payload and persist an `OutboundEntry` to the store.
4. Return `Map<String, SendTicket>` keyed by `recipientAddr`.

**Flush flow (periodic timer or manual):**

1. Guard against concurrent flushes (if already sending, skip).
2. Call `Batcher.buildBatch()` to get the next batch from the store.
3. Advance all event IDs to `EventStatus.sending`.
4. Call `OutboundTransport.sendBatch()`.
5. On success: update store statuses to `sent` (online recipients) or keep `queued` (offline recipients).
6. On failure: advance all event IDs to `EventStatus.failed`.

**Timer:**

`OutboundPipe.start()` creates a `Timer.periodic` with the configured `batchInterval` (default 500ms). Each tick triggers `_flush()`. Call `stop()` to cancel the timer.

### Batcher

`Batcher` assembles the next batch from the `EventStore` with tiered priority:

1. **Tier 1 (call signaling):** `call_offer`, `call_accept`, `call_renegotiate`, `call_candidate` — no cooldown, always first.
2. **Tier 2 (reactions):** `reaction_message` — no cooldown.
3. **Tier 3 (everything else):** standard cooldown (`retryCooldown`, default 60s) before re-attempting events that have already been sent. A hang-up or a decline waits only 5s after each of its first two failed attempts, and those two retries come on top of `maxAttempts`.

The total batch is capped at `maxBatchSize` (default 100, hard-bounded above by `kBatchApiMaxEvents` = 150).

### OutboundTransport

Abstract interface for batch sending:

```dart
abstract class OutboundTransport {
  Future<BatchResult> sendBatch(List<OutboundEnvelope> events);
}
```

`OutboundEnvelope` is the transport-level representation (event ID, wire type string, recipient, encoded payload, timestamp, metadata).

`BatchResult` contains: success flag, server timestamp, and per-recipient `RecipientResult`s (recipient ID + online status).

### SendOptions & Priority

```dart
class SendOptions {
  final EventCodec? codec;    // per-send codec override
  final Priority priority;    // low, normal, high
}
```

Priority levels affect batch ordering in the `Batcher`:

| Priority | Use Case | Batcher Behavior |
|----------|----------|------------------|
| `high`   | Call signaling | Always in Tier 1, no cooldown |
| `normal` | Messages, file metadata | Tier 3, standard cooldown |
| `low`    | Typing indicators, presence | Tier 3, standard cooldown |

---

## Inbound Pipeline

### InboundPipe

`InboundPipe` manages the inbound event lifecycle: **receive → dedup → store → decode → dispatch**.

**Realtime receive flow:**

1. `InboundTransport.events` stream emits `RawInboundEvent`s.
2. `DedupTracker.isDuplicate()` — if already seen, skip.
3. Persist as an `InboundEntry` to the store.
4. `DedupTracker.record()` — mark as seen.

**Queue processing flow (periodic timer):**

1. Guard against concurrent processing and stopping.
2. Fetch the next batch of pending entries from the store (`getPendingInbound`).
3. For each entry:
   a. `markProcessing()` — CAS-style transition from pending to processing.
   b. Send an ACK to the sender (except for `messageAck` events).
   c. Resolve the `EventType` from the wire value.
   d. Decode the raw data via the codec.
   e. Construct an `Envelope` and dispatch to subscribers.
   f. `markProcessed()` on success, `markFailed()` on error.

**ACK sending:**

For every non-ACK inbound event, the pipe sends a `messageAck` event back to the sender via the `OutboundPipe`. This is fire-and-forget (`unawaited`). The ACK payload contains the acknowledged event UUIDs.

**messageAck processing:**

When a `messageAck` event is received inbound, the pipe extracts the list of acknowledged event UUIDs from the payload and calls `OutboundPipe.onDelivered()` for each, advancing those outbound events to `EventStatus.delivered` and removing them from the store.

### Checked Queue Settlement

`CommPipe` and `SecureMessengerImpl` implement the optional
`CheckedInboundQueueSettlement` interface. Its `confirmInboundCommittedChecked(eventId)`
propagates storage failures. The legacy `confirmInboundCommitted` method
remains best effort. Queue settlement alone cannot guarantee durable recovery.

Custom classes that explicitly `implements CommPipe` must add the new member
(or already supply `noSuchMethod`). The abstract `SecureMessenger` interface
is unchanged; consumers can check for the optional capability before using it.

The caller must establish a durable application terminal outcome **before**
requesting queue settlement. An event ID and this result do not authenticate
the sender, bind an account/trust revision, prove a chat commit, or authorize
deleting recoverable content. The host must define the receipt and retention policies. This method sends no ACK and changes
no decode, dispatch, claim or outbound policy for existing callers.

| Result | Queue/ledger observation |
| --- | --- |
| `settled` | A processing/processed/acked row was deleted and its dedup entry recorded in one SQL transaction. |
| `alreadySettled` | The row is absent and its dedup entry still exists. The backend's durability boundary still completes before returning. |
| `notReady` | No row or ledger exists, or the row is pending/quarantined. This operation did not mint a ledger entry or retire a row. |

Pending rows must be claimed through the host's recovery policy before they
become eligible. A legacy dedup entry can record ingestion, so `alreadySettled`
is expressly **not** an application-terminal proof. Likewise, `isDuplicate`
checks both the queued row and the dedup ledger; it cannot prove settlement.
Normal dedup eviction remains in effect; this API adds no permanent receipts.

The storage capabilities are separate:

- `AtomicInboundQueueSettlementStore` provides the synchronous SQL transaction.
  Both `EventStoreSqlite` and raw browser `WebEventStore` implement it.
- `DurableInboundQueueSettlementStore` additionally covers persistence.
  Native SQLite provides it at commit. Browser `FlushingEventStore` requires an
  atomic-capable delegate and successful barriers before and after the operation.
  Raw browser SQLite deliberately does not advertise this capability.

Unsupported stores throw `UnsupportedError` before any settlement mutation.
SQL or browser barrier failures produce the fixed, content-free
`InboundQueueSettlementFailed`. A failed SQL settlement capability stays stopped
on that store instance. A failed browser checked settlement also stops subsequent
checked calls and new receive claims; queued checked calls cannot overtake it.
The raw SQL transaction may have persisted despite a late barrier failure.
Do not report success or reset/replay the ratchet: reopen and inspect durable
queue and application state through the future recovery contract.

Checked browser calls serialize with each other. They are not a transaction
across Signal and chat stores, nor a lock against raw SQL or legacy writers.
Hosts must await their checked calls before closing/wiping storage and supply
the real persistence barrier, never a no-op flush. This capability does not
qualify the separate chat worker's IndexedDB engine or guarantee
power-loss durability beyond the backend's configured storage semantics.

The legacy confirmation path, including browser receive flush suppression,
remains available. Both paths use the same schema and wire format.

### Receive Context Binding

Both public barrels export `ReceiveContextBinding`.
It is immutable comparison data, **not an authenticated receipt**, a trust
decision, a durable terminal result, or permission to ACK/retire content.
Existing codecs and callers do not use it yet. The proposed lifecycle remains
in the [SDK/host integration boundary](../../../docs/integration.md).

Construct it from the exact decoded ciphertext bytes, account/storage generation,
local public identity, canonical sender/device, public identity pin, trust-policy
revision, event type and protocol routing discriminator. It retains only three
SHA-256 digests; no caller-owned buffers, plaintext or ciphertext are retained.
Strings are compared exactly; canonicalization belongs to the authenticated
adapter, not comm_pipe. TOFU is still unverified, regardless of the revision.

| Value | Meaning |
| --- | --- |
| `ciphertextDigest` | Domain-separated digest of the decoded bytes, independent of base64 spelling and outer event ID. |
| `replayKey` | Candidate lookup scoped to generation/local identity and ciphertext. Sender/device, pin/revision, event type and route are excluded so altered outer metadata cannot avoid finding the original candidate. |
| `contextDigest` | Full comparison digest, including `replayKey` and all remaining metadata. `candidate.requireMatches(expected)` throws a fixed `ReceiveContextMismatch` on any difference. |

A future consumer must first find the candidate by `replayKey`, then check its
complete binding before exposing/reusing its outcome. Never look up solely by
`contextDigest` and treat a miss as permission to decrypt again: changing a route
or sender would then create a fresh namespace. A different delivery/event ID is
only another alias; it is deliberately absent from the constructor. Re-encrypted
copies have different ciphertext keys and still need the authenticated logical
message ID and chat deletion/terminal ledger.

The public constructor does **not** authenticate its inputs. An attacker can
construct matching values from known inputs; these hashes are not a MAC or
signature. The future Signal adapter must obtain the actual pin and canonical
sender inside authentication, bind the operation's account generation, reject
unsupported routes, and recheck live trust/generation before applying content.
Persisted metadata also needs integrity protection through the recovery/vault
contract. Comparing two caller-supplied values proves none of those properties.
No opaque receipt is minted by this API.

The v1 encoding is fixed: UTF-8 domain, one NUL byte, then for each ordered field,
its four-byte unsigned big-endian byte length followed by its exact bytes.

| Domain | Ordered fields |
| --- | --- |
| `arx.receive.ciphertext.v1` | ciphertext bytes |
| `arx.receive.replay.v1` | generation UTF-8, local public identity bytes, raw 32-byte ciphertext digest |
| `arx.receive.context.v1` | raw 32-byte replay digest, sender UTF-8, device decimal UTF-8, public pin bytes, opaque revision UTF-8, event type UTF-8, route UTF-8 |

Exposed digests are lowercase hex. Each text field is nonempty, well-formed
UTF-8 and at most 1,024 bytes. Identity/pin fields are 1–4,096 bytes; the library
does not validate their cryptographic format. Device IDs are 0–2,147,483,647
for exact browser/VM representation. Revisions are opaque bounded text, matching
the existing identity-decision API's token shape without interpreting it as a
counter. A decision token alone is not a complete live trust-policy fence: the
future adapter must also account for status changes, acceptance and TOFU policy.
Malformed UTF-16 is rejected rather than collapsed to replacement characters.
Ciphertext must be nonempty and fit the uint32 framing length. Hashing streams
the supplied buffer; this framing ceiling is **not** a safe production payload
budget. Callers must enforce measured decoder/admission/retention limits
before calling the primitive, and enforce protocol-specific field constraints.

Invalid metadata throws a fixed `ReceiveContextBindingInvalid`; implicit string
conversion redacts all metadata/digests. Do not log the explicit digest getters:
they can reveal local activity. There is no storage schema, persisted-record
decoder, cleanup authority, production activation or new dependency in this
slice. Future persisted records must reject unknown binding versions.

### DedupTracker

Thin wrapper around `EventStore.isDuplicate()` and `EventStore.recordProcessed()`. Prevents reprocessing of events that arrive via both the realtime transport and the recovery transport.

The deduplication check queries:
1. The inbound events table (`cp_inbound_events`) — for events currently in the queue.
2. The processed events table (`cp_processed_events`) — for events that have already been processed.

### Dispatcher

Routes decoded `Envelope`s to matching subscriber streams based on channel and optional type filters.

```dart
// Subscribe to all message-channel events
pipe.on(EventChannel.message).listen((envelope) { ... });

// Subscribe only to call offers and accepts
pipe.on(EventChannel.call, types: {EventType.callOffer, EventType.callAccept})
    .listen((envelope) { ... });
```

Internally, each subscription is a `StreamController<Envelope>.broadcast()` with a `SubscriptionFilter`. The `onCancel` callback automatically removes the subscription from the dispatcher.

### InboundTransport

Abstract interface for realtime event reception:

```dart
abstract class InboundTransport {
  Stream<RawInboundEvent> get events;
  Future<void> connect();
  Future<void> disconnect();
  Future<void> waitForConnection({Duration timeout});
  bool get isConnected;
}
```

`RawInboundEvent` carries the wire-level data before decoding:
- `id` — transport-assigned UUID
- `name` — wire event name (maps to `EventType.wireValue`)
- `data` — opaque payload string (may be encrypted)
- `senderAddr` — sender address from the inbound transport payload
- `timestamp` — event timestamp
- `isBusy` — whether the sender indicated they are busy (call-specific)

### Batch Inbound Support

Both the package-level `PusherProtocolInboundTransport` and the app-level `PusherInboundTransport` support **batch inbound frames** — a single WebSocket frame containing multiple events as a JSON array.

**Wire format — single event (unchanged):**
```json
{"uuid":"...","registration_id":"...","timestamp":123,"payload":"..."}
```

**Wire format — batch of events:**
```json
[
  {"name":"direct_message","uuid":"...","registration_id":"...","timestamp":123,"payload":"..."},
  {"name":"incoming_call","uuid":"...","registration_id":"...","timestamp":456,"payload":"..."}
]
```

**Behavior:**
- When the transport receives a frame whose `data` decodes to a `List`, each array element is processed individually.
- Each element may include a `name` field specifying its event type; if absent, the frame-level event name is used as fallback.
- Filtered events (e.g., `update_status`) within a batch are skipped individually — the rest of the batch is still processed.
- Each `RawInboundEvent.data` is re-encoded from the individual element, not the entire array, so codecs receive a single-event JSON string.
- Non-Map elements in the array are silently skipped.
- Empty arrays produce no events.

This batch support replaces the former `FetchTransport` recovery mechanism. The server now pushes all pending events in a single reconnection frame as a batch array.

---

## Status Tracking

`StatusTracker` provides two levels of observability:

**Per-recipient tracking via SendTicket:**

```dart
final tickets = await pipe.send(...);
final ticket = tickets['recipient-registration-id']!;
ticket.status.listen((status) => print('Event ${ticket.eventId}: $status'));
```

**Global status stream:**

```dart
pipe.onStatusChange().listen((event) {
  print(
    'group=${event.groupId} recipient=${event.recipientAddr} '
    'event=${event.eventId} → ${event.status}',
  );
});
```

**Cancellation:**

```dart
bool success = pipe.cancel(eventId);
// or for one recipient ticket
bool success = ticket.cancel();
// Only works while the event is in `queued` status.
```

When cancelled, the `StatusTracker` removes the event from tracking and calls the `onCancelled` callback, which removes the event from the store.

**Manual delivery marking:**

```dart
pipe.markDelivered(eventId);
```

This is called automatically when a `messageAck` is received, but can also be triggered manually for custom delivery confirmation flows.

---

## Persistence — EventStore

### EventStore Interface

The `EventStore` is the persistence backbone. It provides:

**Outbound operations:**
- `enqueue(OutboundEntry)` — insert a new outbound event.
- `dequeueReady(limit, cooldown)` — fetch events ready for the next batch.
- `updateOutboundStatus(eventId, status, sentAt, sendAttempts)` — update status after send.
- `removeCompleted(eventIds)` — delete delivered/cancelled events.
- `hasOutboundEvent(eventId)` — check existence for ACK processing.

**Inbound operations:**
- `storeInbound(InboundEntry)` — persist a raw inbound event.
- `getPendingInbound(limit)` — fetch pending entries for processing.
- `markProcessing(eventId)` — CAS transition (returns false if not pending).
- `markProcessed(eventId)` — mark as successfully processed.
- `markAcked(eventId)` — mark as ACK'd.
- `markFailed(eventId)` — mark as failed.

**Dedup operations:**
- `isDuplicate(eventUuid)` — check inbound + processed tables.
- `recordProcessed(eventUuid)` — insert into processed table.

**Lifecycle:**
- `close()` — release resources.

### EventStoreSqlite Implementation

The package ships with a production-ready SQLite implementation (`EventStoreSqlite`) that manages three tables:

| Table | Purpose |
|-------|---------|
| `cp_outbound_events` | Outbound event queue |
| `cp_inbound_events` | Inbound event queue (pre-decode) |
| `cp_processed_events` | Deduplication ledger |

Use `EventStoreSqlite.open(dbPath:, clock:)` to initialize. The factory handles:
1. Creating the database file and parent directories.
2. Running schema bootstrap on empty databases.
3. Applying forward migrations on existing databases.
4. Validating required tables exist.

### Schema & Migrations

SQLite tracks the schema in `PRAGMA user_version`. See the
[schema history](ARCHITECTURE.md#83-schema-version-history) for each migration.
[EventStoreSqliteSchema](../lib/src/store/impl/event_store_sqlite_schema.dart)
creates the current tables for a new store and applies forward migrations to
older stores in a `BEGIN IMMEDIATE` transaction. A failure rolls back the
transaction. The store rejects a newer schema or an existing unversioned
database with tables.

**Outbound table columns:**

| Column | Type | Description |
|--------|------|-------------|
| `id` | INTEGER PK | auto-increment row ID |
| `group_id` | TEXT | groups rows for multi-recipient sends (v4) |
| `event_id` | TEXT | UUIDv7 event identifier |
| `logical_event_id` | TEXT | Optional logical delivery ID (v14) |
| `type` | TEXT | wire value (e.g., `text_message`) |
| `recipient_registration_id` | TEXT | target recipient |
| `encoded_payload` | TEXT | codec-encoded payload string |
| `created_at` | INTEGER | creation timestamp (ms epoch) |
| `status` | TEXT | `PENDING` or `SUBMITTED` |
| `priority` | INTEGER | 0=low, 1=normal, 2=high |
| `send_attempts` | INTEGER | number of send attempts |
| `sent_at` | INTEGER | last successful submission (ms epoch) |
| `metadata_json` | TEXT | JSON-encoded metadata map |
| `seqno` | INTEGER | per-recipient sequence number, encrypted events only (v5) |
| `replace_key` | TEXT | idempotency key of a replace-by-key enqueue (v9) |
| `last_attempt_at` | INTEGER | last FAILED attempt (ms epoch, v12); the retry cooldown runs from the later of this and `sent_at` |

**Inbound table columns:**

| Column | Type | Description |
|--------|------|-------------|
| `event_id` | TEXT PK | unique event identifier |
| `event_name` | TEXT | wire event name |
| `raw_data` | TEXT | raw payload string |
| `sender_registration_id` | TEXT | sender's registration ID |
| `timestamp` | INTEGER | event timestamp (ms epoch) |
| `status` | TEXT | PENDING/ACKED/PROCESSING/PROCESSED/FAILED |
| `is_busy` | INTEGER | 0 or 1 |
| `seqno` | INTEGER | Sender sequence number |
| `attempts` | INTEGER | Processing attempts |
| `next_attempt_at` | INTEGER | Scheduled retry time |
| `last_error` | TEXT | Last processing error |
| `requeue_count` | INTEGER | Number of times requeued |
| `encryption_type` | TEXT | Encryption routing hint |
| `cleartext_chat_id` | TEXT | Chat identifier for failure routing |

Parked envelopes have a separate table, `cp_inbound_parked`.

---

## Built-in Transports

### PusherProtocolInboundTransport

Located at `lib/src/transport/impl/inbound_transport.dart`.

This is the default `InboundTransport` implementation for WebSocket-based realtime event reception. It is split into two layers:

**PusherInboundRuntime** — a delegate interface that the app provides:
```dart
class PusherInboundRuntime {
  final Stream<InboundFrame> frames;
  final Future<void> Function() connect;
  final Future<void> Function() disconnect;
  final Future<void> Function(Duration timeout) waitForConnection;
  final bool Function() isConnected;
  final FutureOr<void> Function(String, Map<String, dynamic>?)? onFilteredEvent;
  final FutureOr<void> Function()? onConnected;
}
```

**PusherProtocolInboundTransport** — the transport itself:
- Listens to `InboundFrame`s from the runtime.
- Parses JSON payloads, extracts UUID, timestamp, sender, isBusy.
- Filters out configurable event names (default: `feature_flag_updated`, `update_status`, `wont_process`).
- Emits `RawInboundEvent`s to subscribers.
- Falls back to generated IDs / current timestamp when payload fields are missing.

**Convenience factory** for direct Pusher Channels integration:
```dart
PusherProtocolInboundTransport.fromPusherChannels(
  runtimeConfig: PusherChannelsRuntimeConfig(
    host: 'ws.example.com',
    key: 'pusher-app-key',
    channelName: 'private-user-channel',
    authEndpoint: Uri.parse('https://api.example.com/auth'),
    authBearerTokenProvider: () => accessToken,
  ),
);
```

### HttpBatchOutboundTransport

Located at `lib/src/transport/impl/outbound_transport.dart`.

This is the default `OutboundTransport` implementation for HTTP-based batch sending. It:

1. Groups outbound envelopes by type into the expected backend request structure.
2. Sends a single HTTP POST to the configured batch endpoint.
3. Parses the response for success/failure and server timestamp.

**Request body structure:**
```json
{
  "messages": {
    "send": [...],
    "location": [...],
    "user": [...],
    "acknowledge": [...],
    "seen": [...],
    "react": [...]
  },
  "files": {
    "metadata": { "attachment": [...] },
    "candidate": { "add": [...] },
    "offer": [...],
    "accept": [...]
  },
  "calls": {
    "candidate": { "add": [...] },
    "offer": [...],
    "accept": [...],
    "renegotiate": [...]
  },
  "chats": {
    "typing": [...],
    "settings": [...],
    "events": [...]
  },
  "contacts": {
    "restore_ack": [...]
  }
}
```

Each envelope payload contains:
```json
{
  "to": "recipient_registration_id",
  "payload": "encoded_payload_string",
  "uuid": "event_id",
  "timestamp": 1234567890,
  "type": "text_message",
  "is_video": true,        // (if metadata contains isVideo)
  "into": "chat_id",       // (if metadata contains chatId)
  "send_push": true         // (if metadata contains sendPush)
}
```

**Custom HTTP client:** the `post` callback in `HttpBatchOutboundTransportConfig` allows injecting a custom HTTP implementation for testing or for using the app's existing HTTP client with auth headers.

---

## Dependency Injection (CommPipeDI)

`CommPipeDI.register()` wires all components as singletons in a `GetIt` container:

```dart
CommPipeDI.register(
  getIt,
  store: sqliteEventStore,
  inboundTransport: pusherTransport,
  outboundTransport: httpBatchTransport,
  clock: systemClock,
  config: CommPipeConfig(
    batchIntervalMs: 500,
    batchMaxSize: 100,
  ),
);

final pipe = getIt<CommPipe>();
await pipe.start();
```

Components registered:
- `CodecRegistry`
- `StatusTracker`
- `Dispatcher`
- `Clock`
- `Batcher`
- `OutboundPipe`
- `InboundPipe`
- `CommPipe`

Individual components can also be resolved from `GetIt` for testing or direct access:
```dart
final dispatcher = getIt<Dispatcher>();
final statusTracker = getIt<StatusTracker>();
```

---

## Configuration Reference

### CommPipeConfig

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `batchIntervalMs` | `int` | `500` | Milliseconds between automatic batch flushes |
| `batchMaxSize` | `int` | `100` | Maximum events per batch (must be ≤ `kBatchApiMaxEvents` = 150) |
| `defaultCodec` | `EventCodec?` | `null` (PassthroughCodec) | Default codec when no type-specific codec is registered |
| `retryPolicy` | `RetryPolicy` | `exponential(maxAttempts: 5)` | Retry policy (not yet enforced) |
| `retryCooldown` | `Duration` | `60 seconds` | Cooldown before retrying an attempted event |
| `processInterval` | `Duration` | `1 second` | Interval between inbound queue processing ticks |
| `inboundOnLog` | `Function?` | `null` | Logging callback for inbound pipeline |

### BatchConfig

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `maxBatchSize` | `int` | `100` | Maximum events per batch. Hard upper bound is `kBatchApiMaxEvents` (150). |
| `retryCooldown` | `Duration` | `60 seconds` | Cooldown before retrying attempted events |

### `/api/v3/batch` server contract limits

`comm_pipe`'s `HttpBatchOutboundTransport` enforces three backend limits on every outbound batch:

| Constant | Default | Override field on `HttpBatchOutboundTransportConfig` | Effect |
|----------|---------|------------------------------------------------------|--------|
| `kBatchApiMaxEvents` | `150` | `maxEventsPerBatch` | If a batch ever reaches the transport with more than this many events the call is refused (no HTTP) and `BatchResult.success=false` with a `maxEventsPerBatch` error. |
| `kBatchApiMaxInnerPayloadChars` | `16000` | `maxInnerPayloadChars` | Events whose `encodedPayload.length` exceeds this value are rejected locally — they never travel on the wire. The transport synthesises an `EventResult(disposition: rejected)` per oversized event so the existing `OutboundPipe._flush()` rejected-disposition path removes the row and emits a single `EventStatus.failed` for the ticket. |
| `kBatchApiMaxBodyBytes` | `4194304` (4 MiB) | `maxBodyBytes` | UTF-8 size of the whole serialized request body; edge-gateway answers **413** `request_body_too_large` above it. When a batch would exceed it, the transport POSTs the longest **in-order** prefix that fits and returns the rest as `EventDisposition.deferred`. An event that does not fit even on its own is rejected locally (terminal). |

Payload length is measured using Dart `String.length` (UTF-16 code units), matching the JSON-encoded payload string between its surrounding quotes; the body limit is measured in UTF-8 bytes of the JSON actually sent. All three limits are configurable on the transport so backend contract bumps do not require a `comm_pipe` release.

A full legal batch (150 events × 16,000 ASCII characters) is about 2.4 MB, so the body limit only trims batches with non-ASCII payloads or if the per-event caps grow.

**Deferred events.** `EventDisposition.deferred` means "not put on the wire in this request". `OutboundPipe._flush()` leaves a deferred row PENDING with its `send_attempts` and cooldown untouched, whether the rest of the batch succeeded or failed, and the next tick sends it. `BatchResult.deferredEventIds` lists them; `onPostFlush` consumers must not treat a deferred event as sent.

**HTTP 413.** If the server still answers 413 (its limit is below `maxBodyBytes`), the transport halves its body limit for the rest of its lifetime and returns every event of that request as deferred (`success=false`, no attempt spent), so the next flush sends a smaller batch. A 413 for a single-event request cannot be split further: that event is rejected (`rawStatus: 'http_413'`, `success=true`) instead of being retried until the attempts run out.

---

## Usage Examples

### Minimal Setup (Tests)

```dart
import 'package:comm_pipe/comm_pipe.dart';

// Use in-memory fakes for testing
final store = InMemoryEventStore();
final inTransport = FakeInboundTransport();
final outTransport = FakeOutboundTransport();

final pipe = CommPipe(
  config: CommPipeConfig(batchIntervalMs: 100),
  store: store,
  transports: TransportBundle(
    inbound: inTransport,
    outbound: outTransport,
  ),
);

await pipe.start();
```

### Production Setup with DI

```dart
// In your app's service locator setup:
final store = await EventStoreSqlite.open(
  dbPath: '${appDir.path}/comm_pipe.db',
  clock: SystemClock(),
  onLog: (level, msg) => logger.log(level.name, msg),
);

final inboundTransport = PusherProtocolInboundTransport.fromPusherChannels(
  runtimeConfig: PusherChannelsRuntimeConfig(
    host: env.pusherHost,
    key: env.pusherKey,
    channelName: 'private-messages.${user.publicAddress}',
    authEndpoint: Uri.parse('${env.apiBaseUrl}/auth/pusher'),
    authBearerTokenProvider: () => user.accessToken,
  ),
);

final outboundTransport = HttpBatchOutboundTransport(
  config: HttpBatchOutboundTransportConfig(
    endpoint: Uri.parse('${env.apiBaseUrl}/v3/messages/batch'),
    headersProvider: () => {'Authorization': 'Bearer ${user.accessToken}'},
  ),
);

CommPipeDI.register(
  getIt,
  store: store,
  inboundTransport: inboundTransport,
  outboundTransport: outboundTransport,
  clock: SystemClock(),
  config: CommPipeConfig(
    batchIntervalMs: 300,
    inboundOnLog: (level, msg) => logger.log(level.name, msg),
  ),
);

// Register the Signal Protocol codec for encrypted event types
final signalCodec = SignalEventCodec(...);
getIt<CommPipe>().codecs.registerAll(
  [EventType.textMessage, EventType.locationMessage, EventType.contactMessage],
  signalCodec,
);

await getIt<CommPipe>().start();
```

### Sending Events

```dart
final pipe = getIt<CommPipe>();

// Send a text message
final tickets = await pipe.send(
  type: EventType.textMessage,
  payload: {
    'text': 'Hello, world!',
    'chatId': 'chat-uuid',
  },
  recipients: ['recipient-registration-id'],
  metadata: {
    'chatId': 'chat-uuid',
    'sendPush': true,
  },
);
final ticket = tickets['recipient-registration-id']!;

// Track delivery
ticket.status.listen((status) {
  if (status == EventStatus.sent) {
    // Update UI to show single checkmark
  } else if (status == EventStatus.delivered) {
    // Update UI to show double checkmark
  } else if (status == EventStatus.failed) {
    // Show retry button
  }
});

// Send a high-priority call offer
await pipe.send(
  type: EventType.callOffer,
  payload: {'sdp': offerSdp, 'isVideo': true},
  recipients: [calleeRegistrationId],
  options: SendOptions(priority: Priority.high),
  metadata: {'isVideo': true},
);
await pipe.flush(); // Force immediate send for call signaling
```

**Single-recipient usage note (map-returning API):**

```dart
final tickets = await pipe.send(
  type: EventType.textMessage,
  payload: {'text': 'hello'},
  recipients: [recipientRegistrationId],
);
final ticket = tickets[recipientRegistrationId]!;
```

### Subscribing to Inbound Events

```dart
// Subscribe to all message-channel events
pipe.on(EventChannel.message).listen((envelope) {
  switch (envelope.type) {
    case EventType.textMessage:
      handleTextMessage(envelope.payload, envelope.sender!);
      break;
    case EventType.locationMessage:
      handleLocationMessage(envelope.payload, envelope.sender!);
      break;
    // ...
  }
});

// Subscribe to specific call events only
pipe.on(EventChannel.call, types: {EventType.callOffer}).listen((envelope) {
  showIncomingCallUI(envelope);
});

// Subscribe to system events
pipe.on(EventChannel.system).listen((envelope) {
  if (envelope.type == EventType.messageSeen) {
    markMessagesAsSeen(envelope.payload);
  }
});
```

### Tracking Delivery Status

```dart
// Global status listener (useful for logging/analytics)
pipe.onStatusChange().listen((event) {
  analytics.track('event_status', {
    'groupId': event.groupId,
    'recipientAddr': event.recipientAddr,
    'eventId': event.eventId,
    'status': event.status.name,
  });
});

// Retrieve a ticket later
final ticket = pipe.getTicket(eventId);
if (ticket != null) {
  print('Current status: ${ticket.currentStatus}');
}

// Wait for specific delivery status
try {
  await ticket.waitFor(EventStatus.delivered, timeout: Duration(seconds: 30));
  print('Message delivered!');
} on TimeoutException {
  print('Delivery timed out');
}
```

### Registering Custom Codecs

```dart
// Register a Signal Protocol codec for encrypted messages
class SignalEventCodec implements EventCodec {
  @override
  Future<String> encode(Map<String, dynamic> payload, {
    required String recipientId,
    required EventType type,
  }) async {
    final json = jsonEncode(payload);
    final compressed = gzip.encode(utf8.encode(json));
    final encrypted = await signalProtocol.encrypt(compressed, recipientId);
    return base64Encode(encrypted);
  }

  @override
  Future<Map<String, dynamic>> decode(String encoded, {
    required String senderId,
    required EventType type,
  }) async {
    final encrypted = base64Decode(encoded);
    final decrypted = await signalProtocol.decrypt(encrypted, senderId);
    final decompressed = gzip.decode(decrypted);
    return jsonDecode(utf8.decode(decompressed));
  }
}

// Register for message types (encrypted), leave system types on passthrough
pipe.codecs.registerAll([
  EventType.textMessage,
  EventType.directMessage,
  EventType.locationMessage,
  EventType.contactMessage,
  EventType.fileMetadata,
  EventType.reactionMessage,
], signalCodec);
```

### Connection Management

```dart
// Wait for the WebSocket to be connected
await pipe.waitForConnection(timeout: Duration(seconds: 15));
print(pipe.connectionState); // CommPipeConnectionState.connected

// Listen to connection state changes
pipe.onConnectionState().listen((state) {
  switch (state) {
    case CommPipeConnectionState.connected:
      showOnlineIndicator();
      // Pending events are automatically received as a batch
      // frame on reconnection — no manual fetch needed.
      break;
    case CommPipeConnectionState.disconnected:
      showOfflineIndicator();
      break;
    case CommPipeConnectionState.failed:
      showReconnectButton();
      break;
    // ...
  }
});
```

---

## Lifecycle Management

### Starting

```dart
await pipe.start();
// This:
// 1. Starts the outbound batch timer
// 2. Subscribes to the inbound transport stream
// 3. Starts the inbound processing timer
```

### Stopping (temporary)

```dart
pipe.stop();
// Cancels both timers and the transport subscription.
// Events remain in the store for resumption.
// Safe to call start() again.
```

### Shutdown (graceful)

```dart
await pipe.shutdown();
// 1. Disconnects the inbound transport
// 2. Cancels timers and subscriptions
// 3. Waits for in-flight processing to finish
// 4. Closes the event store
```

### Dispose (release all resources)

```dart
pipe.dispose();
// Stops timers, closes all stream controllers,
// disposes all tracked SendTickets.
// The pipe is unusable after this.
```

**Recommended teardown order:**
```dart
pipe.stop();                    // Stop timers
await pipe.shutdown();          // Graceful disconnect + drain
pipe.dispose();                 // Release stream resources
```

---

## Logging

All components accept an optional logging callback:

```dart
void Function(CommPipeLogLevel level, String message)
```

Log levels:
- `debug` — verbose operational details (dequeue counts, status changes)
- `info` — significant lifecycle events (connected, sent batch, processed event)
- `warn` — recoverable issues (empty response, unknown event type)
- `error` — failures (connection error, decode failure, ACK failure)

Log messages follow a structured key=value format:
```
storeInbound eventId=abc-123 eventName=text_message
dequeueReady returning 5 outbound event(s)
failed to process inbound event: eventId=xyz-456 eventName=unknown_type error=...
```

---

## Token Registration Utility

`WalletRegistrationUtil` handles device registration with the signaling server. This is separate from the communication pipeline but ships with the package for convenience.

It handles:
1. Ethereum wallet generation or validation.
2. Signal Protocol identity key generation (identity key pair, signed pre-key, pre-keys).
3. HTTP registration request construction and execution.
4. Response parsing and validation.

```dart
final util = WalletRegistrationUtil();
final details = await util.register(
  baseUrl: 'https://api.example.com',
  mode: TokenRegistrationMode.register,
  apiUserAgentPrefix: 'MyApp/',
  appVersion: '1.0.0',
  buildNumber: '42',
  mtlsSecret: secretValue,
  generateWallet: true,
);
print(details.wallet.publicAddress);
print(details.accessToken);
```

---

## Package Exports

The barrel file `lib/comm_pipe.dart` exports all public symbols:

| Category | Exports |
|----------|---------|
| Core types | `Envelope`, `EventChannel`, `EventStatus`, `EventType`, `InboundEntryStatus`, `AckMessage`, `SendTicket` |
| Outbound | `OutboundPipe`, `Batcher`, `BatchConfig`, `SendOptions`, `Priority` |
| Inbound | `InboundPipe`, `Dispatcher`, `SubscriptionFilter`, `DedupTracker` |
| Codec | `EventCodec`, `PassthroughCodec`, `CodecRegistry` |
| Transport | `InboundTransport`, `RawInboundEvent`, `OutboundTransport`, `OutboundEnvelope`, `BatchResult`, `RecipientResult` |
| Transport impl | `PusherProtocolInboundTransport`, `PusherInboundRuntime`, `InboundFrame`, `PusherChannelsRuntimeConfig`, `PusherInboundTransportConfig`, `HttpBatchOutboundTransport`, `HttpBatchOutboundTransportConfig`, `HttpBatchPostResponse` |
| Store | `EventStore`, `OutboundEntry`, `InboundEntry`, `EventStoreSqlite`, `EventStoreSqliteSchema` |
| Status | `StatusTracker`, `StatusChangeEvent` |
| Logging | `CommPipeLogLevel` |
| DI | `CommPipeDI` |
| Facade | `CommPipe`, `CommPipeConfig`, `TransportBundle`, `RetryPolicy`, `CommPipeConnectionState` |
| Utils | `WalletRegistrationUtil`, `TokenRegistrationDetails`, `WalletIdentity`, `TokenRegistrationMode`, `TokenRegistrationException` |
