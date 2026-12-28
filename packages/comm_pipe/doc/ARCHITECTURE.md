# CommPipe — Architecture

This document is a diagram-heavy companion to the [Developer Guide](GUIDE.md).
It visualises the component layout, data flows, state machines, database schemas,
and event routing of the `comm_pipe` package.

---

## Table of Contents

1. [Package Overview](#1-package-overview)
   - [1.1 Two barrels](#11-two-barrels-the-browser-safe-core-and-the-native-rest)
2. [Component Architecture](#2-component-architecture)
3. [Outbound Data Flow](#3-outbound-data-flow)
4. [Inbound Data Flow](#4-inbound-data-flow)
5. [Event Type System](#5-event-type-system)
6. [Outbound Event Status State Machine](#6-outbound-event-status-state-machine)
7. [Inbound Entry Status State Machine](#7-inbound-entry-status-state-machine)
   - [7.1 The EventStore behaviour contract](#71-the-eventstore-behaviour-contract)
8. [Database Schema (SQLite)](#8-database-schema-sqlite)
9. [Batch API Wire Format](#9-batch-api-wire-format)
10. [Codec Pipeline](#10-codec-pipeline)
11. [Directory Layout](#11-directory-layout)
12. [Heartbeat Liveness Probe](#12-heartbeat-liveness-probe)

---

## 1. Package Overview

`comm_pipe` is a self-contained Dart package that provides a unified,
bidirectional communication pipeline for a messaging application. It manages the
complete lifecycle of **outbound** events (enqueue, encode, batch, send, track)
and **inbound** events (receive, deduplicate, store, decode, dispatch). The
package is transport-agnostic — the app supplies concrete `InboundTransport` and
`OutboundTransport` implementations — and codec-agnostic — the app registers
`EventCodec` implementations for encryption/compression per event type.

```mermaid
graph TB
    App["Application Layer"]

    subgraph CommPipeFacade ["CommPipe (facade)"]
        direction TB
        OP["OutboundPipe"]
        IP["InboundPipe"]
        CR["CodecRegistry"]
        ST["StatusTracker"]
        DI["Dispatcher"]
        ES["EventStore"]
    end

    App -->|"send()"| CommPipeFacade
    App -->|"on(channel)"| CommPipeFacade
    App -->|"onStatusChange()"| CommPipeFacade

    OP --> CR
    OP --> ST
    OP --> ES
    IP --> CR
    IP --> DI
    IP --> ES
```

### 1.1 Two barrels: the browser-safe core and the native rest

| Barrel | Exports | Import it from |
|---|---|---|
| `package:comm_pipe/comm_pipe_core.dart` | everything except the two native-only parts below | browser code, and anything that must stay browser-compilable |
| `package:comm_pipe/comm_pipe.dart` | `comm_pipe_core.dart` + `EventStoreSqlite` + `WalletRegistrationUtil` | native code (unchanged API) |

- `EventStoreSqlite` requires `sqlite3` and `dart:ffi`. `WalletRegistrationUtil` uses `dart:io` and `web3dart`.
- [The native boundary test](../test/native_only_boundary_test.dart) checks that the browser entry point cannot reach native-only importers through the package's own files.
- **Nothing under `src/` may import `comm_pipe.dart`.** Doing so would drag the store into the core.

**The transports' HTTP fallbacks sit behind a conditional seam.** `HttpBatchOutboundTransport` and `HttpFetchInboundTransport` fall back to a built-in client only when their config injects no `post` / `get`. That fallback lives in `src/transport/impl/http/default_http.dart`, a conditional barrel:
- **`default_http_io.dart`** (native) is a `dart:io` `HttpClient`.
- **`default_http_web.dart`** (under `dart.library.js_interop`) has **no client**. It throws `UnsupportedError` naming the field to inject.
- **A browser composition root must inject `post` and `get`**, as the native app already always does (`lib/di/secure_messenger_module.dart`).
- comm_pipe deliberately ships no browser fallback client yet. That is a scope decision, not a dependency cost: `package:http` and `package:web` already resolve in the core's web closure through `dart_pusher_channels`.

---

## 2. Component Architecture

The diagram below shows every major class and how they relate to each other.

```mermaid
graph LR
    subgraph facade ["CommPipe Facade"]
        CP["CommPipe"]
    end

    subgraph outbound ["Outbound Subsystem"]
        OP["OutboundPipe"]
        BA["Batcher"]
        OT["OutboundTransport\n(abstract)"]
    end

    subgraph inbound ["Inbound Subsystem"]
        IP["InboundPipe"]
        DD["DedupTracker"]
        IT["InboundTransport\n(abstract)"]
    end

    subgraph shared ["Shared Components"]
        CR["CodecRegistry"]
        ST["StatusTracker"]
        DS["Dispatcher"]
        ES["EventStore\n(abstract)"]
        CK["Clock\n(abstract)"]
    end

    subgraph impls ["Built-in Implementations"]
        HTTP["HttpBatchOutbound\nTransport"]
        PSH["PusherProtocol\nInboundTransport"]
        SQL["EventStoreSqlite"]
        SC["SystemClock"]
        PC["PassthroughCodec"]
    end

    subgraph di ["Dependency Injection"]
        DIF["CommPipeDI"]
    end

    CP --> OP
    CP --> IP
    CP --> DS
    CP --> ST
    CP --> CR

    OP --> BA
    OP --> OT
    OP --> CR
    OP --> ST
    OP --> ES
    OP --> CK

    IP --> IT
    IP --> DD
    IP --> ES
    IP --> CR
    IP --> DS
    IP -->|"ACK via"| OP
    IP --> CK

    DD --> ES
    DD --> CK
    BA --> ES

    OT -.->|"impl"| HTTP
    IT -.->|"impl"| PSH
    ES -.->|"impl"| SQL
    CK -.->|"impl"| SC

    DIF -->|"registers all\ninto GetIt"| CP
```

### Key Relationships

| Owner | Dependency | Purpose |
|-------|-----------|---------|
| `CommPipe` | `OutboundPipe` | Enqueue and send outbound events |
| `CommPipe` | `InboundPipe` | Receive and process inbound events |
| `CommPipe` | `Dispatcher` | Fan-out decoded envelopes to subscribers |
| `CommPipe` | `StatusTracker` | Track outbound delivery lifecycle |
| `CommPipe` | `CodecRegistry` | Resolve per-type encode/decode codecs |
| `OutboundPipe` | `Batcher` | Assemble store rows into transport batches |
| `OutboundPipe` | `OutboundTransport` | HTTP POST batch to server |
| `InboundPipe` | `InboundTransport` | Receive raw events from Pusher WebSocket |
| `InboundPipe` | `DedupTracker` | Prevent reprocessing duplicate events |
| `InboundPipe` | `OutboundPipe` | Send ACK responses back through outbound path |

---

## 3. Outbound Data Flow

### 3.1 Single Send — Happy Path

```mermaid
sequenceDiagram
    participant App
    participant CP as CommPipe
    participant OP as OutboundPipe
    participant CR as CodecRegistry
    participant ES as EventStore
    participant ST as StatusTracker
    participant BA as Batcher
    participant OT as OutboundTransport
    participant SRV as Server

    App->>CP: send(type, payload, recipients)
    CP->>OP: enqueue(type, payload, recipients)

    loop For each recipient
        OP->>ST: trackRecipient(groupId, eventId, addr)
        ST-->>OP: SendTicket
        OP->>CR: resolve(type).encode(payload, recipientId)
        CR-->>OP: encodedPayload
        OP->>ES: enqueue(OutboundEntry)
    end

    OP-->>CP: Map of recipientAddr to SendTicket
    CP-->>App: Map of recipientAddr to SendTicket

    Note over BA: Timer fires (every 500ms)
    BA->>ES: dequeueReady(limit, cooldown)
    ES-->>BA: List of OutboundEntry

    BA-->>OP: List of OutboundEnvelope
    OP->>ST: advance(eventId, sending)

    OP->>OT: sendBatch(envelopes)
    OT->>SRV: POST api/v3/batch
    SRV-->>OT: BatchResult(success, recipients)
    OT-->>OP: BatchResult

    alt Success + recipient online + needsAck
        OP->>ES: updateOutboundStatus(eventId, sent)
        OP->>ST: advance(eventId, sent)
        Note over ST: Waits for peer ACK...
    else Success + recipient online + noAck
        OP->>ES: removeCompleted(eventId)
        OP->>ST: advance(eventId, sent)
        OP->>ST: advance(eventId, deliveredNoAck)
    else Failure
        OP->>ST: advance(eventId, failed)
    end
```

### 3.2 Multi-Recipient Fanout

When `recipients` contains multiple addresses, `OutboundPipe.enqueue()` creates
one `OutboundEntry` and one `SendTicket` per recipient, all sharing the same
`groupId`. The caller receives `Map<String, SendTicket>` keyed by recipient
address. Each ticket tracks its own delivery lifecycle independently.

```mermaid
graph TB
    SendCall["CommPipe.send(\nrecipients: A, B, C\n)"]

    SendCall --> EA["OutboundEntry\neventId=id-1\nrecipient=A\ngroupId=grp-1"]
    SendCall --> EB["OutboundEntry\neventId=id-2\nrecipient=B\ngroupId=grp-1"]
    SendCall --> EC["OutboundEntry\neventId=id-3\nrecipient=C\ngroupId=grp-1"]

    EA --> TA["SendTicket id-1"]
    EB --> TB["SendTicket id-2"]
    EC --> TC["SendTicket id-3"]

    TA --> ResultMap["Map\nA: ticket-1\nB: ticket-2\nC: ticket-3"]
    TB --> ResultMap
    TC --> ResultMap
```

### 3.3 ACK Delivery Confirmation

When a peer receives the event and sends `message_ack` back, the inbound pipe
processes the ACK and calls `OutboundPipe.onDelivered(eventId)`:

```mermaid
sequenceDiagram
    participant Peer
    participant SRV as Server
    participant IT as InboundTransport
    participant IP as InboundPipe
    participant OP as OutboundPipe
    participant ST as StatusTracker
    participant ES as EventStore

    Peer->>SRV: message_ack(acknowledgedEventUuids)
    SRV->>IT: push via WebSocket
    IT->>IP: RawInboundEvent(message_ack)
    IP->>IP: decode AckMessage
    IP->>OP: onDelivered(eventId)
    OP->>ST: advance(eventId, delivered)
    OP->>ES: removeCompleted(eventId)
```

---

## 4. Inbound Data Flow

### 4.1 Receive and Process — Happy Path

```mermaid
sequenceDiagram
    participant SRV as Server
    participant IT as InboundTransport
    participant IP as InboundPipe
    participant DD as DedupTracker
    participant ES as EventStore
    participant CR as CodecRegistry
    participant DS as Dispatcher
    participant App

    SRV->>IT: Pusher WebSocket event
    IT->>IP: RawInboundEvent(id, name, data, senderAddr)

    IP->>DD: isDuplicate(id)?
    alt Duplicate
        DD-->>IP: true
        Note over IP: Skip silently
    else New event
        DD-->>IP: false
        IP->>ES: storeInbound(InboundEntry)
        IP->>DD: record(id)
    end

    Note over IP: processQueue timer fires (every 1s)

    IP->>ES: getPendingInbound(limit=100)
    ES-->>IP: List of InboundEntry

    loop For each entry
        IP->>ES: markProcessing(eventId)

        IP->>CR: resolve(eventType).decode(rawData, senderId)
        CR-->>IP: decoded payload

        alt eventType.ack == needsAck
            IP->>IP: sendAck(eventId, senderAddr)
            Note over IP: Enqueues message_ack\nvia OutboundPipe
        end

        IP->>DS: dispatch(Envelope)
        DS->>App: Stream event on matching channel

        IP->>ES: markProcessed(eventId)
    end
```

### 4.2 Deduplication

`DedupTracker` delegates to `EventStore` for persistence:

```mermaid
graph LR
    subgraph DedupCheck ["isDuplicate(eventId)"]
        A["Check cp_inbound_events\nfor eventId"] -->|found| DUP["Return true"]
        A -->|not found| B["Check cp_processed_events\nfor eventId"]
        B -->|found| DUP
        B -->|not found| NEW["Return false"]
    end

    subgraph Eviction ["Periodic eviction (every 1h)"]
        E["DELETE FROM cp_processed_events\nWHERE recorded_at < cutoff"]
    end
```

### 4.3 Dispatcher Subscription Model

The `Dispatcher` fans out decoded `Envelope`s to subscribers by `EventChannel`.
Subscribers can optionally filter to specific `EventType`s within a channel.

```mermaid
graph TB
    IP["InboundPipe"] -->|"dispatch(envelope)"| DS["Dispatcher"]

    DS --> CH_MSG["channel: message"]
    DS --> CH_CALL["channel: call"]
    DS --> CH_PRES["channel: presence"]
    DS --> CH_SYS["channel: system"]
    DS --> CH_OTH["channel: other"]

    CH_MSG --> S1["Subscriber A\n(all message types)"]
    CH_MSG --> S2["Subscriber B\n(directMessage only)"]
    CH_PRES --> S3["Subscriber C\n(userOnline, userOffline)"]
    CH_SYS --> S4["Subscriber D\n(all system types)"]
```

---

## 5. Event Type System

### 5.1 EventType Constants

Every event type has a unique `wireValue` used on the transport layer, belongs to
an `EventChannel`, originates from an `EventSource`, may require an ACK, and maps
to a position in the batch JSON tree via `batchNode`.

#### Sender-origin Events (outbound-capable)

| wireValue | Channel | ACK | batchNode |
|-----------|---------|-----|-----------|
| `direct_message` | message | needsAck | `messages.send` |
| `user_message` | other | needsAck | `messages.user` |
| `location_message` | message | needsAck | `messages.location` |
| `file_metadata` | message | needsAck | `files.metadata.attachment` |
| `file_group` | message | needsAck | `files.metadata.group` |
| `message_reaction` | other | needsAck | `messages.react` |
| `message_reaction_ack` | other | needsAck | — |
| `seen_message` | other | needsAck | `messages.seen` |
| `message_deleted` | other | needsAck | `messages.delete` |
| `message_delete_ack` | other | needsAck | — |
| `audio_metadata` | other | needsAck | — |
| `file_offer_candidate_add` | other | needsAck | — |
| `file_offer_create` | other | needsAck | — |
| `file_offer_accept` | other | needsAck | — |
| `incoming_call` | other | needsAck | `calls.offer` |
| `accepted_call` | other | needsAck | `calls.accept` |
| `renegotiate_call` | other | needsAck | `calls.renegotiate` |
| `call_candidate_add` | other | needsAck | `calls.candidate.add` |
| `chat_settings` | message | needsAck | `chats.settings` |
| `chat_event` | message | needsAck | `chats.events` |
| `chat_add` | message | needsAck | `chats.add` |
| `chat_typing` | presence | needsAck | `chats.typing` |
| `message_ack` | system | noAck | `messages.acknowledge` |
| `restore_ack` | system | needsAck | `contacts.restore_ack` |

#### Server-origin Events with batchNode (bidirectional)

These events have `source: server` but carry a `batchNode`, meaning the app
can also send them outbound via the batch API (e.g. end/reject a call locally,
or delete a chat).

| wireValue | Channel | ACK | batchNode |
|-----------|---------|-----|-----------|
| `chat_deleted` | system | noAck | `chats.delete` |
| `end_call` | other | noAck | `calls.end` |
| `reject_call` | other | noAck | `calls.reject` |

#### Server-origin Events (inbound only)

| wireValue | Channel | Description |
|-----------|---------|-------------|
| `contacts` | presence | Full contact list snapshot |
| `online_contacts` | presence | Online contact list update |
| `user_online` | presence | Single user came online |
| `user_offline` | presence | Single user went offline |
| `low_prekeys_count` | system | Signal prekey replenishment needed |
| `user_deleted` | system | User account deleted |
| `update_status` | other | Status hash update |
| `user_status_change` | other | User status/presence change |
| `delete_user_data` | other | Wipe user data command |
| `feature_flag_updated` | other | Feature flag changed |
| `force_shutdown` | other | Force app shutdown |
| `push_notification` | other | Server-sent push notification |
| `regenerate_signal_keys` | other | Signal key regeneration command |
| `support_status_changed` | other | Support agent status change |
| `conversation_deleted` | other | Conversation removed |
| `chat_delete_ack` | other | Chat deletion acknowledged |

### 5.2 EventChannel Routing

```mermaid
graph LR
    subgraph message ["EventChannel.message"]
        M1["direct_message"]
        M2["location_message"]
        M3["file_metadata"]
        M6["file_group"]
        M4["chat_settings"]
        M5["chat_event"]
        M6["chat_add"]
    end

    subgraph presence ["EventChannel.presence"]
        P1["user_online"]
        P2["user_offline"]
        P3["chat_typing"]
        P4["contacts"]
        P5["online_contacts"]
    end

    subgraph system ["EventChannel.system"]
        S1["message_ack"]
        S2["restore_ack"]
        S3["chat_deleted"]
        S4["low_prekeys_count"]
        S5["user_deleted"]
    end

    subgraph other ["EventChannel.other"]
        O1["user_message"]
        O2["message_reaction"]
        O3["seen_message"]
        O4["message_deleted"]
        O5["incoming_call"]
        O6["accepted_call"]
        O7["end_call"]
        O8["reject_call"]
        O9["...12 more"]
    end
```

---

## 6. Outbound Event Status State Machine

`EventStatus` tracks the delivery lifecycle of a single outbound event.
Terminal states close the `SendTicket` stream.

```mermaid
stateDiagram-v2
    [*] --> queued

    queued --> encoding : codec starts
    queued --> cancelled : cancel()

    encoding --> sending : handed to transport

    sending --> sent : server confirmed (needsAck)
    sending --> deliveredNoAck : server confirmed (noAck)
    sending --> failed : transport error

    sent --> delivered : peer ACK received
    sent --> failed : retry exhausted

    delivered --> [*]
    deliveredNoAck --> [*]
    failed --> [*]
    cancelled --> [*]
```

### Terminal States

| Status | Meaning | Stream closed? |
|--------|---------|----------------|
| `delivered` | Peer acknowledged receipt | Yes |
| `deliveredNoAck` | Server confirmed, no ACK required | Yes |
| `failed` | Exhausted retries or transport error | Yes |
| `cancelled` | Caller cancelled before sending | Yes |

---

## 7. Inbound Entry Status State Machine

`InboundEntryStatus` tracks the processing lifecycle of a single inbound event
in the store.

```mermaid
stateDiagram-v2
    [*] --> pending : storeInbound()

    pending --> processing : markProcessing() / markProcessingMany()

    processing --> processed : markDispatched()
    processing --> acked : markAcked()
    processed --> acked : markAcked()

    processing --> pending : markRetryable()
    processing --> failed : markQuarantined()

    processing --> pending : requeueInFlight()
    processed --> pending : requeueInFlight()
    acked --> pending : requeueInFlight()

    processing --> [*] : markProcessed() / markFailed() / markCommitted() [deleted]
    processed --> [*] : deleteDispatched() / markCommitted() [deleted]
    acked --> [*] : deleteDispatched() / markCommitted() [deleted]
    failed --> [*] : deleteQuarantinedBefore() [deleted]
```

### Notes

- **Every transition is guarded on its source state.** On a row in any other
  state, or on an unknown id, a call is a no-op. `markProcessing` claims a
  `pending` row exactly once, even under concurrent calls.
- **`failed` (quarantined) is sticky.** Only `deleteQuarantinedBefore` (by
  event `timestamp`, strict) and `clear` remove it.
- **`markRetryable` sets the retry state.** It sets `attempts`,
  `nextAttemptAt` and `lastError`; it does not increment them.
  `getPendingInbound(nowMs:)` holds the row back until `nextAttemptAt`
  (inclusive). `EventStoreSqlite.markProcessing` does not check it; the
  contract leaves that open.
- **`requeueInFlight` runs at startup.** It returns every in-flight row
  (`processing`, `processed`, `acked`) to `pending`, keeps `attempts`, and
  counts the rows it moved.
- **The poison cap.** A row already requeued 5 times goes to `failed`
  instead, and is not counted. The requeue count is durable.
- **The dedup ledger (`cp_processed_events`) is independent of the row.**
  - `recordProcessed` and `storeInboundRecordingProcessed` stamp it with the
    store clock. SQLite keeps the first stamp on a repeat; the contract
    leaves that open.
  - `evictProcessedBefore` removes records by that stamp (strict).
  - `isDuplicate` is true for a retained row in any state, or for a ledger
    record.

### 7.1 The `EventStore` behaviour contract

**What the contract is.** `test/store/event_store_contract.dart` defines
`defineEventStoreContract(label:, createHarness:, maxRequeues:)`: 79
behaviour cases over the abstract `EventStore`. A backend binds it with a
harness that opens fresh storage, reopens the same storage, and disposes it.
It covers the areas below, including durability across close and reopen:

- the outbound queue, with its tiers, cooldown and attempt cap;
- seqnos;
- the inbound state machine above;
- the dedup ledger;
- `clear`.

**Who binds it.**
- `EventStoreSqlite` is bound in `event_store_sqlite_contract_test.dart`.
- The browser store binds the same suite.
- SQLite-only assertions (PRAGMA, WAL, schema, raw `sqlite3.open`) stay in
  `event_store_sqlite_test.dart`.

**It stays browser-clean.** It imports only `comm_pipe_core.dart` and
`package:test`. The host's
`scripts/web_compile_probes/event_store_contract_probe.dart` compiles it
for JS and Wasm in CI, so an import that drags in `sqlite3` / `dart:ffi`
fails the build. It has no `1 << n` beyond 31 bits: dart2js truncates
shifts to 32 bits.

The shared contract tests check these behaviours across storage backends.

- **Cooldown runs from the last attempt.** `incrementSendAttempts` stamps
  `last_attempt_at` (schema v12, additive and nullable) and `dequeueReady`
  holds a tier-3 row until the cooldown has elapsed since that stamp or its
  `sent_at`. Before, cooldown read `sent_at` alone, which the pipe writes only
  on success, so a failed send was retried on the very next 500 ms tick and
  burned its whole attempt budget in seconds. Call signaling and
  `message_reaction` skip the cooldown, as they always did. A hang-up or a
  decline waits 5 seconds after each of its first two failed attempts, then
  the cooldown; those two retries come on top of `maxAttempts`.
- **Order is wire-type tier, then age.** `Priority` is stored and
  round-tripped but is not an ordering input; `Batcher`'s doc now says so.
- **Only two outbound states persist.** `sent`-like statuses store SUBMITTED;
  every other status, `failed` and `cancelled` included, stores PENDING. A
  terminal outcome is `removeCompleted`.
- **A duplicate outbound id is ignored** (first write wins, like
  `storeInbound`).
- **`hasPendingOutbound` counts PENDING rows only.**
- **`storeInbound` keeps the status and the retry fields** it is given.
- **`updateLastInboundSeqno` is last-seen, not a high-water mark:** a peer
  that reinstalls restarts at 1 and the watermark follows. The gap check is diagnostic.
- **The seqno tie-break is global**, which is harmless because seqnos only
  compare within one sender.
- **`deleteDispatched` takes every acked row**, never-dispatched included,
  which is safe only because the pipe serialises the sweep against its own
  processing loop.
- The poison cap and the source-state guards on the inbound transitions are
  documented on their members.

Still open, and a backend may do either: `markDispatched` on an acked row, a
claim during backoff, whether re-recording a dedup id restamps it,
`getPendingInbound` with a non-positive limit, and a second live instance on
the same storage.

**What its header records:**
- **The default-bodied members that are required:**
  - `findReplaceableByKey`;
  - `findPendingEventIdsByMetadata`;
  - `getInboundById`;
  - `close`, for a store holding a handle.

  Their default bodies would silently break a caller. The other six
  default-bodied members are optimisations. (The contract also covers metadata values that require JSON escaping.)

---

## 8. Database Schema (SQLite)

### 8.1 Entity-Relationship Diagram

```mermaid
erDiagram
    cp_outbound_events {
        INTEGER id PK "AUTOINCREMENT"
        TEXT group_id "shared across recipients"
        TEXT event_id "UUIDv7"
        TEXT type "wireValue"
        TEXT recipient_registration_id
        TEXT encoded_payload
        INTEGER created_at "ms epoch"
        TEXT status "PENDING | SUBMITTED"
        INTEGER priority "0=low 1=normal 2=high"
        INTEGER send_attempts
        INTEGER sent_at "ms epoch, nullable"
        TEXT metadata_json
        INTEGER seqno "nullable, encrypted events only"
        TEXT replace_key "nullable, replace-by-key enqueue"
        TEXT logical_event_id "nullable, logical delivery ID"
        INTEGER last_attempt_at "ms epoch, nullable: last FAILED attempt (v12)"
    }

    cp_outbound_seqno {
        TEXT recipient_addr PK
        INTEGER next_seqno "starts at 1"
    }

    cp_inbound_events {
        TEXT event_id PK
        TEXT event_name "wireValue"
        TEXT raw_data "opaque payload"
        TEXT sender_registration_id
        INTEGER timestamp "ms epoch"
        TEXT status "PENDING | ACKED | PROCESSING | PROCESSED | FAILED"
        INTEGER is_busy "0 or 1"
        INTEGER seqno "nullable, encrypted events only"
        INTEGER attempts
        INTEGER next_attempt_at
        TEXT last_error
        INTEGER requeue_count
        TEXT encryption_type
        TEXT cleartext_chat_id
    }

    cp_inbound_parked {
        TEXT event_id PK
        INTEGER park_seq
        TEXT event_name
        TEXT sender_addr
        INTEGER timestamp
        TEXT payload_json
        INTEGER awaits_durable_commit
        INTEGER redeliveries
        INTEGER parked_at
        TEXT cleartext_chat_id
    }

    cp_inbound_seqno {
        TEXT sender_addr PK
        INTEGER last_seqno "0 = no messages validated yet"
    }

    cp_processed_events {
        TEXT event_uuid PK
        INTEGER recorded_at "ms epoch"
    }
```

### 8.2 Indexes

| Table | Index | Columns | Purpose |
|-------|-------|---------|---------|
| `cp_outbound_events` | `idx_cp_outbound_ready` | `status, type, created_at, sent_at` | Batch dequeue query |
| `cp_outbound_events` | `idx_cp_outbound_event_id` | `event_id` | Lookup by event ID |
| `cp_outbound_events` | `idx_cp_outbound_replace_key` | `replace_key, recipient_registration_id, status` | Replace a queued event |
| `cp_outbound_events` | `idx_cp_outbound_logical_delivery` | `logical_event_id, recipient_registration_id` | Look up a logical delivery |
| `cp_inbound_events` | `idx_cp_inbound_pending` | `status, timestamp` | Pending queue scan |
| `cp_processed_events` | `idx_cp_processed_recorded_at` | `recorded_at` | Eviction cutoff query |

### 8.3 Schema Version History

| Version | Migration | Changes |
|---------|-----------|---------|
| v1 | (initial) | 3 base tables created |
| v2 | v1 -> v2 | Added `priority` and `metadata_json` columns to outbound; created indexes |
| v3 | v2 -> v3 | Added `idx_cp_processed_recorded_at` index for dedup eviction |
| v4 | v3 -> v4 | Added `group_id` column to outbound for multi-recipient fanout |
| v5 | v4 -> v5 | Added `seqno` column to outbound; created `cp_outbound_seqno` table |
| v6 | v5 -> v6 | Added `seqno` column to inbound; created `cp_inbound_seqno` table |
| v7 | v6 -> v7 | Added `attempts`, `next_attempt_at`, `last_error` to inbound (durable retry) |
| v8 | v7 -> v8 | Added `requeue_count` to inbound (poison cap) |
| v9 | v8 -> v9 | Added `replace_key` column and index to outbound (replace-by-key sends) |
| v10 | v9 -> v10 | Added `encryption_type` to inbound (routing hint) |
| v11 | v10 -> v11 | Added `cleartext_chat_id` to inbound (failure routing) |
| v12 | v11 -> v12 | Added `last_attempt_at` to outbound (the retry cooldown runs from the last failed attempt) |
| v13 | v12 -> v13 | Added `cp_inbound_parked` for parked inbound envelopes |
| v14 | v13 -> v14 | Added nullable `logical_event_id` and a logical delivery index to the outbound table |

See [EventStoreSqliteSchema](../lib/src/store/impl/event_store_sqlite_schema.dart) for the current SQLite schema and migration steps.

### 8.4 Outbound Priority Tiers

The `Batcher` dequeues events in tiered priority order:

| Tier | Event Types | Cooldown |
|------|------------|----------|
| 1 (highest) | `incoming_call`, `accepted_call`, `renegotiate_call`, `call_candidate_add` | None |
| 2 | `message_reaction` | None |
| 3 (default) | All other types | Respects `retryCooldown` (default 60s); `end_call`, `reject_call`, `call_e2e_end` and `call_e2e_reject` wait 5s after the first two failed attempts and get two attempts more |

---

## 9. Batch API Wire Format

### 9.1 Endpoint

```
POST api/v3/batch
```

### 9.2 Request Schema

Each event is placed into the JSON tree at the path specified by its
`EventType.batchNode`. The tree structure:

```json
{
  "messages": {
    "send":        [],
    "user":        [],
    "acknowledge": [],
    "seen":        [],
    "delete":      [],
    "location":    [],
    "react":       [],
    "session_heal":[],
    "consumed":    []
  },
  "files": {
    "metadata": {
      "attachment": [],
      "group": []
    }
  },
  "calls": {
    "candidate": {
      "add":       []
    },
    "offer":       [],
    "accept":      [],
    "reject":      [],
    "end":         [],
    "renegotiate": []
  },
  "chats": {
    "settings":    [],
    "delete":      [],
    "typing":      [],
    "events":      [],
    "add":         []
  },
  "contacts": {
    "restore_ack": []
  }
}
```

### 9.3 batchNode Mapping

```mermaid
graph TB
    subgraph root ["api/v3/batch"]
        subgraph messages ["messages"]
            MS["send\n(direct_message)"]
            MU["user\n(user_message)"]
            MA["acknowledge\n(message_ack)"]
            MSN["seen\n(seen_message)"]
            MD["delete\n(message_deleted)"]
            ML["location\n(location_message)"]
            MR["react\n(message_reaction)"]
        end

        subgraph files ["files"]
            subgraph filesMeta ["metadata"]
                FA["attachment\n(file_metadata)"]
                FG["group\n(file_group)"]
            end
        end

        subgraph calls ["calls"]
            CO["offer\n(incoming_call)"]
            CA["accept\n(accepted_call)"]
            CRJ["reject\n(reject_call)"]
            CE["end\n(end_call)"]
            CRN["renegotiate\n(renegotiate_call)"]
            subgraph callsCandidate ["candidate"]
                CCA["add\n(call_candidate_add)"]
            end
        end

        subgraph chats ["chats"]
            CS["settings\n(chat_settings)"]
            CDL["delete\n(chat_deleted)"]
            CT["typing\n(chat_typing)"]
            CEV["events\n(chat_event)"]
            CA["add\n(chat_add)"]
        end

        subgraph contacts ["contacts"]
            CRA["restore_ack\n(restore_ack)"]
        end
    end
```

### 9.4 Individual Event Payload Shape

Each array element in the batch tree follows this shape:

```json
{
  "to": "<recipientAddr>",
  "payload": "<encoded string (may be encrypted)>",
  "uuid": "<UUIDv7 eventId>",
  "timestamp": 1712345678123,
  "type": "<wireValue>"
}
```

### 9.5 Response Shape

```json
{
  "success": true,
  "timestamp": 1712345678456,
  "recipients": [
    { "registration_id": "<addr>", "is_online": true }
  ]
}
```

---

## 10. Codec Pipeline

### 10.1 Encode (Outbound)

```mermaid
graph LR
    Payload["payload\n(Map)"] --> CR["CodecRegistry\n.resolve(type)"]
    CR --> EC["EventCodec\n.encode(payload,\nrecipientId, type)"]
    EC --> EP["encodedPayload\n(String)"]
    EP --> OT["OutboundTransport\n.sendBatch()"]
```

### 10.2 Decode (Inbound)

```mermaid
graph LR
    IT["InboundTransport"] --> RD["rawData\n(String)"]
    RD --> CR["CodecRegistry\n.resolve(type)"]
    CR --> EC["EventCodec\n.decode(rawData,\nsenderId, type)"]
    EC --> Payload["decoded payload\n(Map)"]
    Payload --> DS["Dispatcher"]
```

### 10.3 Codec Implementations

| Codec | Purpose | When Used |
|-------|---------|-----------|
| `PassthroughCodec` | JSON encode/decode, no encryption | Default fallback; used for presence, system events |
| App-provided `SignalEventCodec` | Signal Protocol encryption + compression | Registered for `directMessage`, `locationMessage`, call types, etc. |

The `CodecRegistry` resolves codecs in this priority order:

1. Per-call override (via `SendOptions.codec`)
2. Type-specific registration (via `codecs.register(type, codec)`)
3. Default codec (configured in `CommPipeConfig.defaultCodec` or `PassthroughCodec`)

---

## 11. Directory Layout

```
lib/
├── comm_pipe.dart                          # Public API barrel (28 exports)
└── src/
    ├── comm_pipe.dart                      # CommPipe facade, CommPipeConfig, RetryPolicy, TransportBundle
    ├── codec/
    │   ├── codec_registry.dart             # CodecRegistry — per-type codec resolution
    │   ├── event_codec.dart                # EventCodec abstract — encode/decode contract
    │   └── passthrough_codec.dart          # PassthroughCodec — JSON pass-through (no encryption)
    ├── di/
    │   └── comm_pipe_di.dart               # CommPipeDI — GetIt singleton registration
    ├── heartbeat/
    │   └── heartbeat_controller.dart       # HeartbeatController + HeartbeatConfig — self-liveness probe + watchdog
    ├── inbound/
    │   ├── dedup_tracker.dart              # DedupTracker — duplicate event prevention + eviction
    │   ├── dispatcher.dart                 # Dispatcher — fan-out to channel/type subscribers
    │   └── inbound_pipe.dart              # InboundPipe — receive, dedup, store, decode, dispatch, ACK
    ├── logging/
    │   └── comm_pipe_log_level.dart        # CommPipeLogLevel enum
    ├── outbound/
    │   ├── batcher.dart                    # Batcher + BatchConfig — priority-ordered batch assembly
    │   ├── outbound_pipe.dart              # OutboundPipe — enqueue, encode, batch, send, track
    │   └── send_options.dart               # SendOptions + Priority enum
    ├── status/
    │   └── status_tracker.dart             # StatusTracker + StatusChangeEvent — delivery lifecycle
    ├── store/
    │   ├── event_store.dart                # EventStore abstract + OutboundEntry, InboundEntry models
    │   └── impl/
    │       ├── event_store_sqlite.dart     # EventStoreSqlite — SQLite-backed EventStore
    │       └── event_store_sqlite_schema.dart  # Schema DDL, migrations, validation
    ├── time/
    │   ├── clock.dart                      # Clock abstract — injectable time source
    │   └── impl/
    │       └── system_clock.dart           # SystemClock — real DateTime.now()
    ├── transport/
    │   ├── inbound_transport.dart          # InboundTransport abstract + RawInboundEvent
    │   ├── outbound_transport.dart         # OutboundTransport abstract + OutboundEnvelope, BatchResult
    │   └── impl/
    │       ├── inbound_transport.dart      # PusherProtocolInboundTransport — Pusher WebSocket
    │       └── outbound_transport.dart     # HttpBatchOutboundTransport — HTTP POST batch
    ├── types/
    │   ├── envelope.dart                   # Envelope — universal event wrapper (inbound + outbound)
    │   ├── event_ack.dart                  # EventAck enum — needsAck / noAck (internal)
    │   ├── event_channel.dart              # EventChannel enum — message, call, presence, system, other
    │   ├── event_source.dart               # EventSource enum — sender / server
    │   ├── event_status.dart               # EventStatus enum + EventStatusX extension
    │   ├── event_type.dart                 # EventType — 42+ typed event constants with wire values (host-owned)
    │   ├── inbound_entry_status.dart       # InboundEntryStatus enum — pending, acked, processing, etc.
    │   ├── send_ticket.dart                # SendTicket — Completer-based delivery tracking handle
    │   └── messages/
    │       ├── ack_message.dart            # AckMessage — structured ACK payload
    │       └── heartbeat_message.dart      # HeartbeatMessage — minimal {t,s} liveness payload
    └── utils/
        └── token_registration_util.dart    # WalletRegistrationUtil — HTTP token/key registration
```

## 12. Heartbeat Liveness Probe

An **optional, default-off** self-heartbeat that detects and recovers from
"stale-`connected`" inbound sockets — the case where the OS has silently
suspended the WebSocket but `InboundTransport.isConnected` still reports
`true` (notably iOS background suspension).

### 12.1 How it works

```
                 every tick (= T/2)
   ┌─────────────────────────────────────────────┐
   │ HeartbeatController                          │
   │  idle += tick   (reset to 0 on any realtime  │
   │                  frame via recordActivity)   │
   │                                              │
   │  idle ≥ T            → sendHeartbeat()        │
   │  idle ≥ T × mult     → forceReconnect()       │
   └─────────────────────────────────────────────┘
```

1. `InboundPipe` records activity on **every realtime frame** (the heartbeat
   echo included). Fetch-transport (HTTP recovery) frames do **not** count —
   they are not Pusher liveness.
2. When the socket is idle for `T` (default 10 s), `InboundPipe._sendHeartbeat`
   enqueues a minimal, plaintext `EventType.commPipeHeartbeat`
   (`{"t":<sentAtMs>,"s":<seq>}`) addressed to **this device's own address**
   and flushes it via the normal batch path (`messages.heartbeat` node).
3. The backend echoes the self-addressed event back over Pusher. The echo is a
   realtime frame → it resets the idle clock (proving end-to-end liveness) and
   is consumed by `processQueue` purely to log round-trip time. It is **never
   dispatched** to app subscribers and (being `noAck`) is **never ACKed**.
4. If no realtime frame (echo or otherwise) arrives within `T × mult`
   (default 1.5 → 15 s), the watchdog calls `InboundTransport.reconnect()` — a
   hard `disconnect()` + `connect()` that ignores the stale `isConnected`
   flag — then resets its idle clock to avoid a reconnect storm.

### 12.2 Design properties

- **Connection-gated.** The probe and watchdog only operate while the transport
  is *presumed connected* (`isConnected() == true`). When the transport is
  known-disconnected the controller suspends — it sends no probe and forces no
  reconnect, since there is nothing to probe, no echo to expect, and the
  transport's own reconnect path owns recovery. Idle is held at 0 while
  suspended, so the first probe after reconnection is a full `T` away. This
  scopes the feature precisely to the stale-`connected` case it exists to catch.
- **Modular / removable.** All logic lives in `heartbeat/heartbeat_controller.dart`
  plus a handful of null-safe hooks in `InboundPipe`. With the feature disabled
  no controller is constructed and the pipe behaves exactly as pre-CP-43.
- **Deterministic & dependency-free.** Idle is accumulated by tick count, not
  wall clock, so the controller needs no `Clock` and is fully unit-testable via
  an injected timer factory (no `fake_async`).
- **Intrinsic type.** `EventType.commPipeHeartbeat` (wire value `heartbeat`,
  batch node `messages.heartbeat`) is force-included by `EventTypeRegistry`
  and bound to `PassthroughCodec` by both `CommPipeDI` and the `CommPipe`
  factory — exactly like `commPipeAck`.

### 12.3 Configuration

Off by default. Enabled via `CommPipeConfig`:

```dart
CommPipeConfig(
  heartbeatEnabled: true,
  heartbeatInterval: Duration(seconds: 10),     // T
  heartbeatReconnectMultiplier: 1.5,            // reconnect at T × 1.5
  heartbeatSelfAddrProvider: () => myRegistrationId, // re-read at send time
)
```

`SecureMessengerConfig` exposes the same four knobs and forwards them verbatim.
In the app, `SecureMessengerModule.init` enables it with the device
`registrationId` as the self-address provider (`HEARTBEAT_INTERVAL_MS`).

### 12.4 Dedicated log channel

Heartbeat logs (send, echo/RTT, stale-detection, watchdog reconnect, and the
controller lifecycle) emit at normal severities (`info`/`warn`/`error`) but
through a **separate sink** so they can be filtered, levelled, and grepped
independently of ordinary inbound traffic:

- `CommPipeConfig.heartbeatOnLog` — when set, every heartbeat line routes here;
  when `null`, lines transparently fall back to `inboundOnLog` (pre-CP-43
  behaviour). `InboundPipe._logHeartbeat` implements the fallback.
- `SecureMessengerLogConfig.commPipeHeartbeat` forwards a resolved sink into
  `heartbeatOnLog`.
- In the app this is the runtime-adjustable `LogSlot.commPipeHeartbeat`
  (default `info`, group `secureMessengerPipe`), so heartbeats get their own
  toggle in the log-levels settings screen — independent of
  `LogSlot.commPipeInbound`.

This is intentionally a routing channel, **not** a new `LogLevel`: the shared
`pipe_log` severity ladder is consumed via `satisfies()` (index compare), so a
non-severity enum value there would make "show only heartbeats" impossible
without also unmuting all other inbound debug/info lines.
