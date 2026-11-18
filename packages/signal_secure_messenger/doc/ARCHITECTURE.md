# signal_secure_messenger — Architecture

This document describes the component layout, data flows, construction
sequence, adapter internals, and public API surface of the
`signal_secure_messenger` package.

---

## Table of Contents

1. [Role](#1-role)
2. [Package Stack](#2-package-stack)
3. [Design Principles](#3-design-principles)
4. [Component Architecture](#4-component-architecture)
5. [Public API Surface](#5-public-api-surface)
6. [SecureMessenger Interface](#6-securemessenger-interface)
7. [Construction & Wiring](#7-construction--wiring)
8. [Adapter Layer](#8-adapter-layer)
9. [Outbound Data Flow (send)](#9-outbound-data-flow-send)
10. [Inbound Data Flow (receive)](#10-inbound-data-flow-receive)
11. [Registration Flow](#11-registration-flow)
12. [Pre-Key Replenishment Flow](#12-pre-key-replenishment-flow)
13. [Peer Restore / Session Reset Flow](#13-peer-restore--session-reset-flow)
14. [File Encryption Flow](#14-file-encryption-flow)
15. [Secure Channel Events](#15-secure-channel-events)
16. [Storage & Databases](#16-storage--databases)
17. [Logging Architecture](#17-logging-architecture)
18. [HTTP Utilities](#18-http-utilities)
19. [CLI Tool (secure_comm)](#19-cli-tool-secure_comm)
20. [Testing](#20-testing)
21. [Directory Layout](#21-directory-layout)

---

## 1. Role

`signal_secure_messenger` is the **single package** the application layer
depends on for all secure messaging functionality. It composes two internal
packages — `comm_pipe` (transport) and `signal_crypto` (encryption) — behind a
unified `SecureMessenger` interface.

The application never imports `comm_pipe` or `signal_crypto` directly. Types
needed by the app (`Envelope`, `EventType`, `EventChannel`, `SendTicket`, etc.)
are re-exported through this package's barrel.

---

## 2. Package Stack

```mermaid
graph TB
    subgraph app ["Application Layer (lib/)"]
        A["Imports ONLY:<br/>signal_secure_messenger.dart<br/><br/>Injects: SecureMessenger<br/><br/>ZERO knowledge of: encryption,<br/>sessions, keys, codecs, CommPipe,<br/>signal_crypto, libsignal_protocol_dart"]
    end

    subgraph ssm ["packages/signal_secure_messenger"]
        direction TB
        subgraph pub ["PUBLIC (barrel)"]
            SM["SecureMessenger (interface)"]
            SMF["SecureMessengerFactory (builder)"]
            FER["FileEncryptionResult"]
            SCE["SecureChannelEvent"]
            SMC["SecureMessengerConfig"]
            RE["Re-exports: Envelope, EventType,<br/>EventChannel, SendTicket, EventStatus,<br/>StatusChangeEvent, CommPipeConnectionState"]
        end
        subgraph internal ["INTERNAL (src/adapters/)"]
            SEC["SignalEventCodec"]
            CRA["CryptoRegistrationAdapter"]
            CPA["CryptoPreKeyAdapter"]
            CSA["CryptoSessionAdapter"]
            CEA["CryptoEventAdapter"]
            APK["ApiPreKeyProvider"]
            FES["FileEncryptionServiceImpl"]
        end
    end

    subgraph deps ["Internal Dependencies"]
        CP["packages/comm_pipe<br/>Transport pipeline"]
        SC["packages/signal_crypto<br/>Signal Protocol encryption"]
    end

    app --> ssm
    ssm --> CP
    ssm --> SC
```

### Text Representation

```
┌──────────────────────────────────────────────────────────┐
│                    Application Layer (lib/)                │
│  Imports ONLY: signal_secure_messenger.dart               │
│  Injects: SecureMessenger                                │
│  ZERO knowledge of: encryption, sessions, keys, codecs,  │
│  CommPipe, signal_crypto, libsignal_protocol_dart         │
└──────────────┬───────────────────────────────────────────┘
               │
┌──────────────▼───────────────────────────────────────────┐
│         packages/signal_secure_messenger                   │
│                                                           │
│  ┌─ PUBLIC (signal_secure_messenger.dart) ──────────────┐ │
│  │ SecureMessenger (interface)                            │ │
│  │ SecureMessengerFactory (builder)                       │ │
│  │ FileEncryptionResult, SecureChannelEvent               │ │
│  │ SecureMessengerConfig                                  │ │
│  │ Re-exports: Envelope, EventType, EventChannel,        │ │
│  │   SendTicket, EventStatus, StatusChangeEvent,         │ │
│  │   CommPipeConnectionState                              │ │
│  └──────────────────────────────────────────────────────┘ │
│                                                           │
│  ┌─ INTERNAL (src/adapters/) ────────────────────────────┐ │
│  │ SignalEventCodec         → implements EventCodec       │ │
│  │ CryptoRegistrationAdapter                              │ │
│  │ CryptoPreKeyAdapter                                    │ │
│  │ CryptoSessionAdapter                                   │ │
│  │ CryptoEventAdapter                                     │ │
│  │ ApiPreKeyProvider                                      │ │
│  │ FileEncryptionServiceImpl                              │ │
│  └──────────────────────────────────────────────────────┘ │
│                                                           │
│  Depends on: comm_pipe, signal_crypto                     │
└──────────┬───────────────────────┬───────────────────────┘
           │                       │
┌──────────▼──────────┐  ┌─────────▼──────────────────────┐
│  packages/comm_pipe  │  │  packages/signal_crypto         │
│                      │  │                                 │
│  CommPipe facade     │  │  SignalCodec (encode/decode)    │
│  OutboundPipe        │  │  CryptoKeyManager               │
│  InboundPipe         │  │  FileCryptoService               │
│  CodecRegistry       │  │  Store interfaces                │
│  EventCodec iface    │  │  All libsignal types (hidden)   │
│  Transport ifaces    │  │                                 │
└──────────────────────┘  └─────────────────────────────────┘
```

---

## 3. Design Principles

| Principle | Enforcement |
|-----------|-------------|
| **Single package dependency** | App imports only `signal_secure_messenger.dart` |
| **Single interface** | Every app component injects `SecureMessenger` |
| **Zero crypto imports** | No `signal_crypto`, `CryptoKeyManager`, `libsignal_protocol_dart` in `lib/` |
| **Zero transport imports** | No `comm_pipe` in `lib/` (types re-exported through barrel) |
| **Encryption is invisible** | `send()` takes plaintext, `on()` returns plaintext |
| **Sessions are automatic** | Only server-driven `onPeerRestored()` — no manual session management |
| **Swappable** | Replace this package with a different implementation — app code unchanged |
| **Testable** | Mock `SecureMessenger` in tests — one interface to stub |

---

## 4. Component Architecture

```mermaid
graph LR
    subgraph facade ["SecureMessengerImpl"]
        SMI["SecureMessengerImpl"]
    end

    subgraph transport ["Transport (CommPipe)"]
        CPI["CommPipe"]
    end

    subgraph adapters ["Crypto Adapters"]
        CRA["CryptoRegistration<br/>Adapter"]
        CPA["CryptoPreKey<br/>Adapter"]
        CSA["CryptoSession<br/>Adapter"]
        CEA["CryptoEvent<br/>Adapter"]
        FES["FileEncryption<br/>ServiceImpl"]
    end

    subgraph codec ["Codec Bridge"]
        SEC["SignalEventCodec"]
        APK["ApiPreKeyProvider"]
    end

    subgraph signal_crypto ["signal_crypto"]
        SGC["SignalCodec"]
        KM["CryptoKeyManager"]
        FC["FileCryptoService"]
        ES["CryptoEventStream"]
    end

    subgraph comm_pipe ["comm_pipe"]
        OP["OutboundPipe"]
        IP["InboundPipe"]
        CR["CodecRegistry"]
    end

    SMI --> CPI
    SMI --> CRA
    SMI --> CPA
    SMI --> CSA
    SMI --> CEA
    SMI --> FES

    SEC -->|"implements EventCodec"| CR
    SEC --> SGC
    APK -->|"implements PreKeyProvider"| SGC

    CRA --> KM
    CPA --> KM
    CSA --> SGC
    CEA --> ES
    FES --> FC

    CPI --> OP
    CPI --> IP
    CPI --> CR
```

### Key Relationships

| Component | Delegates To | Responsibility |
|-----------|-------------|----------------|
| `SecureMessengerImpl` | `CommPipe` | All messaging, delivery tracking, connection lifecycle |
| `SecureMessengerImpl` | `CryptoRegistrationAdapter` | Key generation for registration |
| `SecureMessengerImpl` | `CryptoPreKeyAdapter` | Pre-key replenishment |
| `SecureMessengerImpl` | `CryptoSessionAdapter` | Peer session reset |
| `SecureMessengerImpl` | `CryptoEventAdapter` | Secure channel event bridging |
| `SecureMessengerImpl` | `FileEncryptionServiceImpl` | File encrypt/decrypt |
| `SignalEventCodec` | `SignalCodec` | Per-message encrypt/decrypt (via CommPipe's CodecRegistry) |
| `ApiPreKeyProvider` | App-injected callback | Fetching peer pre-key bundles from server |

---

## 5. Public API Surface

The barrel file (`signal_secure_messenger.dart`) exports exactly these symbols:

### Own Types

| Export | Source | Purpose |
|--------|--------|---------|
| `SecureMessenger` | `src/secure_messenger.dart` | Abstract interface — the app's single dependency |
| `SecureMessengerFactory` | `src/secure_messenger_factory.dart` | Builder — creates a fully-wired `SecureMessenger` |
| `FileEncryptionResult` | `src/types/file_encryption_result.dart` | Result of `encryptFile()` — encrypted file + opaque key |
| `SecureChannelEvent` | `src/types/secure_channel_event.dart` | Sealed class for UI-facing transport events |
| `SecureChannelRefreshed` | `src/types/secure_channel_event.dart` | Peer re-established secure channel |
| `SecureChannelReset` | `src/types/secure_channel_event.dart` | Peer re-registered / restored |
| `SecureMessengerConfig` | `src/types/secure_messenger_config.dart` | Configuration for factory (batch settings, logging callbacks) |
| `defaultConsoleLogConfig` | `src/logging/messenger_console_log.dart` | Console log config factory (thresholds typed on pipe_log `LogLevel`) |
| `stdoutWritelnLong` | `src/logging/stdout_long_write.dart` | Long-line stdout helper |

### Re-exports from comm_pipe

| Symbol | Purpose |
|--------|---------|
| `Envelope` | Universal event wrapper (inbound + outbound) |
| `EventType` | event-type-agnostic — the transport handles any registered type; see the host's `AppEventTypes` for the current catalogue (includes `file_group` from PRD-152) |
| `EventChannel` | Routing channels: message, call, presence, system, other |
| `SendTicket` | Delivery tracking handle (Completer-based) |
| `EventStatus` | Outbound delivery lifecycle status |
| `StatusChangeEvent` | Status change notification |
| `CommPipeConnectionState` | WebSocket connection state |

### Re-exports from pipe_log

| Symbol | Purpose |
|--------|---------|
| `LogLevel` | Unified log level enum shared by comm_pipe, signal_crypto and this package |
| `LogFn` | `void Function(LogLevel level, String message)` log callback typedef |

---

## 6. SecureMessenger Interface

`SecureMessenger` is the only interface the app interacts with. It is organized
into functional sections:

```mermaid
graph TB
    subgraph SecureMessenger ["SecureMessenger Interface"]
        direction TB
        subgraph messaging ["Messaging"]
            send["send(type, payload, recipients) → Map‹String, SendTicket›"]
            on["on(channel, types?) → Stream‹Envelope›"]
            flush["flush()"]
        end
        subgraph tracking ["Delivery Tracking"]
            onStatusChange["onStatusChange() → Stream‹StatusChangeEvent›"]
            getTicket["getTicket(eventId) → SendTicket?"]
            markDelivered["markDelivered(eventId)"]
        end
        subgraph connection ["Connection Lifecycle"]
            start["start()"]
            stop["stop()"]
            waitForConnection["waitForConnection(timeout)"]
            connectionState["connectionState (getter)"]
            onConnectionState["onConnectionState() → Stream"]
        end
        subgraph registration ["Registration"]
            generateRegistrationFields["generateRegistrationFields() → Map"]
            onRegistrationConfirmed["onRegistrationConfirmed(address)"]
        end
        subgraph peer ["Peer Lifecycle"]
            onPeerRestored["onPeerRestored(peerId)"]
        end
        subgraph files ["File Attachments"]
            encryptFile["encryptFile(file, messageId) → FileEncryptionResult"]
            decryptFile["decryptFile(encryptedFile, outputPath, key) → File"]
        end
        subgraph events ["Secure Channel Events"]
            onSecureChannelEvent["onSecureChannelEvent() → Stream‹SecureChannelEvent›"]
        end
        subgraph teardown ["Teardown"]
            shutdown["shutdown()"]
            dispose["dispose()"]
        end
    end
```

### Method Reference

| Section | Method | Description |
|---------|--------|-------------|
| **Messaging** | `send()` | Encrypts, batches, and sends a plaintext payload to recipients |
| | `on()` | Subscribes to inbound events on a channel; returns plaintext |
| | `flush()` | Force-flushes the outbound queue immediately |
| **Delivery** | `onStatusChange()` | Stream of outbound delivery status transitions |
| | `getTicket()` | Look up a `SendTicket` by event ID |
| | `markDelivered()` | Notify that a peer received an event |
| **Connection** | `start()` | Start WebSocket, HTTP batch, inbound processing |
| | `stop()` | Stop transports (safe to call multiple times) |
| | `waitForConnection()` | Blocks until the real-time channel connects |
| | `connectionState` | Current `CommPipeConnectionState` |
| | `onConnectionState()` | Stream of connection state changes |
| **Registration** | `generateRegistrationFields()` | Returns opaque crypto fields for the registration API |
| | `onRegistrationConfirmed()` | Persists keys locally after server confirms |
| **Peer** | `onPeerRestored()` | Resets the secure session; next message auto-establishes |
| **Files** | `encryptFile()` | Encrypts a file; returns encrypted file + opaque key |
| | `decryptFile()` | Decrypts a file using the opaque key from the sender |
| **Events** | `onSecureChannelEvent()` | Stream of `SecureChannelRefreshed` / `SecureChannelReset` |
| **Teardown** | `shutdown()` | Graceful async shutdown |
| | `dispose()` | Synchronous resource cleanup |

---

## 7. Construction & Wiring

The app uses `SecureMessengerFactory.create()` to build a `SecureMessenger`
instance. The factory accepts app-provided dependencies and wires everything
internally.

### 7.1 Factory Inputs

| Parameter | Type | Source |
|-----------|------|--------|
| `inboundTransport` | `InboundTransport` | App-created (e.g. `PusherProtocolInboundTransport`) |
| `outboundTransport` | `OutboundTransport` | App-created (e.g. `HttpBatchOutboundTransport`) |
| `eventStore` | `EventStore` | App-created (e.g. `EventStoreSqlite`) |
| `protocolStore` | `SignalProtocolStore` | App-created (persisted Signal sessions/keys) |
| `fetchPreKeys` | `Future<RemotePreKeyData> Function(String)` | App HTTP callback |
| `uploadPreKeys` | `Future<void> Function(PreKeyBatchPayload)` | App HTTP callback |
| `encryptionPolicy` | `EncryptionPolicy` | Optional (default: `defaultPolicy`) |
| `config` | `SecureMessengerConfig` | Optional (batch settings, logging callbacks) |

### 7.2 Internal Wiring Sequence

```mermaid
sequenceDiagram
    participant App
    participant SMF as SecureMessengerFactory
    participant SGC as SignalCodec
    participant SEC as SignalEventCodec
    participant CP as CommPipe
    participant KM as CryptoKeyManager
    participant CRA as CryptoRegistrationAdapter
    participant CPA as CryptoPreKeyAdapter
    participant CSA as CryptoSessionAdapter
    participant CEA as CryptoEventAdapter
    participant FES as FileEncryptionServiceImpl

    App->>SMF: create(transports, store, protocolStore, callbacks, config)

    Note over SMF: 1. Signal codec pipeline
    SMF->>SGC: new SignalCodec(encryption, decryption, compression, preKeyProvider, sessions)
    SMF->>SEC: new SignalEventCodec(codec: signalCodec)

    Note over SMF: 2. CommPipe with SignalEventCodec as default codec
    SMF->>CP: new CommPipe(config: defaultCodec=signalEventCodec, store, transports)

    Note over SMF: 3. Crypto adapters
    SMF->>KM: new CryptoKeyManager(keyGenerator, protocolStore)
    SMF->>CRA: new CryptoRegistrationAdapter(keyManager)
    SMF->>CPA: new CryptoPreKeyAdapter(keyManager, uploadPreKeys)
    SMF->>CSA: new CryptoSessionAdapter(signalCodec)
    SMF->>CEA: new CryptoEventAdapter(cryptoEventStream)
    SMF->>FES: new FileEncryptionServiceImpl(fileCrypto: AES-GCM)

    Note over SMF: 4. Compose into facade
    SMF-->>App: SecureMessengerImpl(commPipe, registration, preKeys, session, events, fileEncryption)
```

### 7.3 What the Factory Constructs Internally

| Component | signal_crypto Type | Purpose |
|-----------|-------------------|---------|
| `SignalCryptoEventStreamImpl` | Event sink | Receives crypto-level events (channel refresh/reset) |
| `ApiPreKeyProvider` | `PreKeyProvider` | Wraps app-provided `fetchPreKeys` callback |
| `SignalEncryptionService` | — | Signal Protocol encrypt |
| `SignalDecryptionService` | — | Signal Protocol decrypt |
| `CompressionService` | — | Payload compression |
| `SignalSessionService` | — | Session health checks |
| `SignalCodec` | — | Compose encrypt → compress → encode pipeline |
| `SignalEventCodec` | `EventCodec` | Bridge `SignalCodec` to CommPipe's `EventCodec` |
| `CommPipe` | — | Transport facade (outbound + inbound pipes) |
| `SignalCryptoKeyManager` | `CryptoKeyManager` | Identity key, signed pre-key, one-time pre-key management |
| `SignalKeyGenerator` | — | libsignal key pair generation |
| `CryptoRegistrationAdapter` | — | Registration key generation + commit |
| `CryptoPreKeyAdapter` | — | Pre-key batch generate → upload → commit |
| `CryptoSessionAdapter` | — | Peer session reset |
| `CryptoEventAdapter` | — | Crypto event → SecureChannelEvent bridge |
| `AesGcmEncryptionService` | — | Symmetric file encryption |
| `SignalFileCryptoService` | `FileCryptoService` | File encrypt/decrypt |
| `FileEncryptionServiceImpl` | — | File crypto adapter with key serialization |

---

## 8. Adapter Layer

Each adapter bridges a specific capability from `signal_crypto` to the app-facing
`SecureMessenger` interface. Adapters own zero crypto logic — they translate
calls and types.

### 8.1 SignalEventCodec

Bridges CommPipe's `EventCodec` to signal_crypto's `SignalCodec`. Registered as
the **default codec** in CommPipe's `CodecRegistry`, meaning all outbound events
are encrypted and all inbound events are decrypted automatically.

```mermaid
graph LR
    CP["CommPipe<br/>CodecRegistry"] -->|"resolve(type)"| SEC["SignalEventCodec<br/>(implements EventCodec)"]
    SEC -->|"encode/decode"| SGC["SignalCodec<br/>(signal_crypto)"]
    SGC --> ENC["SignalEncryptionService"]
    SGC --> DEC["SignalDecryptionService"]
    SGC --> CMP["CompressionService"]
    SGC --> PKP["ApiPreKeyProvider"]
```

| Direction | CommPipe calls | SignalEventCodec delegates to |
|-----------|---------------|------------------------------|
| Outbound | `encode(payload, recipientId, type)` | `SignalCodec.encode(payload, recipientId, wireValue)` |
| Inbound | `decode(encoded, senderId, type)` | `SignalCodec.decode(encoded, senderId, wireValue)` |

### 8.2 CryptoRegistrationAdapter

Manages the two-phase registration flow:

1. **`generateRegistrationFields()`** — generates identity key, signed pre-key,
   and one-time pre-keys via `CryptoKeyManager`. Returns opaque fields the app
   merges into the registration API request.
2. **`onRegistrationConfirmed(address)`** — persists the keys locally after the
   server confirms. Throws `StateError` if called without a preceding generate.

The adapter holds `_pendingKeys` between the two phases, cleared on commit.

### 8.3 CryptoPreKeyAdapter

Handles the full pre-key replenishment lifecycle in one call:

```
replenishPreKeys() → generate batch → upload to server → commit locally
```

Triggered internally by `SecureMessengerImpl` when a `low_prekeys_count` event
arrives on the system channel. Not exposed in the public `SecureMessenger`
interface. The `uploadPreKeys` callback is app-injected — the adapter has no
HTTP knowledge.

### 8.4 CryptoSessionAdapter

Single method: `onPeerRestored(peerId)` → calls `SignalCodec.resetPeerSession()`.
The next message to that peer auto-establishes a new session.

### 8.5 CryptoEventAdapter

Subscribes to the internal `CryptoEventStream` and re-emits app-facing sealed
`SecureChannelEvent` types:

| Crypto Event | SecureChannelEvent |
|-------------|-------------------|
| `PeerSecureChannelRefreshed` | `SecureChannelRefreshed(peerId)` |
| `PeerSecureChannelReset` | `SecureChannelReset(peerId)` |

### 8.6 ApiPreKeyProvider

Implements signal_crypto's `PreKeyProvider` by delegating to an app-provided
`fetchPreKeys` HTTP callback. Zero HTTP knowledge — the callback is injected.

### 8.7 FileEncryptionServiceImpl

Wraps signal_crypto's `FileCryptoService` (AES-256-GCM) for file attachments:

| Method | Behavior |
|--------|----------|
| `encryptFile(file, messageId)` | Encrypts file → serializes key material (key, IV, authTag) as opaque base64 string |
| `decryptFile(encryptedFile, outputPath, key)` | Deserializes opaque key → decrypts file |

Key material serialization format:

```json
base64(json({
  "k": base64(aes_key),
  "i": base64(iv),
  "a": base64(auth_tag)
}))
```

---

## 9. Outbound Data Flow (send)

The entire encryption pipeline is invisible to the caller. `send()` accepts
plaintext and returns delivery tracking handles.

```mermaid
sequenceDiagram
    participant App
    participant SM as SecureMessenger
    participant CP as CommPipe
    participant CR as CodecRegistry
    participant SEC as SignalEventCodec
    participant SGC as SignalCodec
    participant PKP as ApiPreKeyProvider
    participant SRV as Server

    App->>SM: send(type, plaintext, recipients)
    SM->>CP: send(type, plaintext, recipients)

    loop For each recipient
        CP->>CR: resolve(type)
        CR-->>CP: SignalEventCodec (default codec)
        CP->>SEC: encode(payload, recipientId, type)
        SEC->>SGC: encode(payload, recipientId, wireValue)

        alt No existing session
            SGC->>PKP: fetchPreKeys(recipientId)
            PKP->>SRV: GET /v3/user/{id}/prekey
            SRV-->>PKP: PreKeyBundle
            SGC->>SGC: establish session
        end

        SGC->>SGC: compress → encrypt (Signal Protocol)
        SGC-->>SEC: ciphertext
        SEC-->>CP: ciphertext
        CP->>CP: enqueue to EventStore
    end

    CP-->>SM: Map‹String, SendTicket›
    SM-->>App: Map‹String, SendTicket›

    Note over CP: Batcher fires → batch POST → delivery tracking
```

---

## 10. Inbound Data Flow (receive)

```mermaid
sequenceDiagram
    participant SRV as Server
    participant IT as InboundTransport
    participant CP as CommPipe
    participant CR as CodecRegistry
    participant SEC as SignalEventCodec
    participant SGC as SignalCodec
    participant DS as Dispatcher
    participant SM as SecureMessenger
    participant App

    SRV->>IT: Pusher WebSocket event
    IT->>CP: RawInboundEvent(ciphertext)

    CP->>CP: dedup, store, mark processing

    CP->>CR: resolve(type)
    CR-->>CP: SignalEventCodec
    CP->>SEC: decode(ciphertext, senderId, type)
    SEC->>SGC: decode(ciphertext, senderId, wireValue)
    SGC->>SGC: decrypt (Signal Protocol) → decompress
    SGC-->>SEC: plaintext payload
    SEC-->>CP: plaintext payload

    CP->>DS: dispatch(Envelope with plaintext)
    DS->>SM: Stream event
    SM->>App: Stream‹Envelope› (plaintext)
```

---

## 11. Registration Flow

The registration flow is a two-phase process where the app never sees or
understands the crypto fields.

```mermaid
sequenceDiagram
    participant App
    participant SM as SecureMessenger
    participant CRA as CryptoRegistration<br/>Adapter
    participant KM as CryptoKeyManager
    participant SRV as Server

    Note over App: Phase 1: Generate
    App->>SM: generateRegistrationFields()
    SM->>CRA: generateRegistrationFields()
    CRA->>KM: generateRegistrationKeys()
    KM-->>CRA: RegistrationKeyPayload (identity, signed pre-key, OTPs)
    CRA->>CRA: hold in _pendingKeys
    CRA-->>SM: opaque Map‹String, dynamic›
    SM-->>App: opaque Map‹String, dynamic›

    Note over App: App sends to server
    App->>SRV: POST /v3/restore/challenge, then POST /v3/restore (crypto fields + signed challenge)
    SRV-->>App: success (username, accessToken)

    Note over App: Phase 2: Commit
    App->>SM: onRegistrationConfirmed(address)
    SM->>CRA: onRegistrationConfirmed(address)
    CRA->>KM: commitRegistrationKeys(pendingKeys, address)
    KM->>KM: persist identity key pair, signed pre-key, one-time pre-keys
    CRA->>CRA: clear _pendingKeys
```

### Registration Fields Mapping

The `CryptoRegistrationAdapter` returns these opaque fields:

| Adapter Field | Server Field | Content |
|--------------|-------------|---------|
| `public_identity_key` | `identity_key` | Base64 public identity key |
| `public_signed_pre_key` | `signed_prekey` | Base64 public signed pre-key |
| `signed_pre_key_signature` | `signed_prekey_signature` | Base64 signature |
| `signed_pre_key_id` | `signed_prekey_id` | Integer ID |
| `one_time_pre_keys[].id` | `prekeys[].id` | Integer ID |
| `one_time_pre_keys[].public_key` | `prekeys[].key` | Base64 public key |

The field name translation (adapter → server) is handled by
`RegistrationHttpClient` or the app's own API layer.

---

## 12. Pre-Key Replenishment Flow

Handled internally when CommPipe dispatches a `low_prekeys_count` event on the
system channel. The app never sees this event — `SecureMessengerImpl.start()`
subscribes to it and auto-triggers replenishment.

```mermaid
sequenceDiagram
    participant SRV as Server
    participant CP as CommPipe
    participant SM as SecureMessengerImpl
    participant CPA as CryptoPreKeyAdapter
    participant KM as CryptoKeyManager

    SRV->>CP: low_prekeys_count event (system channel)
    CP->>SM: _onLowPrekeys(envelope) [internal listener]
    SM->>CPA: replenishPreKeys()

    CPA->>KM: generatePreKeyBatch()
    KM-->>CPA: PreKeyBatchPayload

    CPA->>SRV: uploadPreKeys(batch) [app-injected callback]
    SRV-->>CPA: success

    CPA->>KM: commitPreKeyBatch(batch)
    KM->>KM: persist new one-time pre-keys locally
```

---

## 13. Peer Restore / Session Reset Flow

When the server signals that a contact restored or re-registered:

```mermaid
sequenceDiagram
    participant SRV as Server
    participant App
    participant SM as SecureMessenger
    participant CSA as CryptoSessionAdapter
    participant SGC as SignalCodec

    SRV->>App: restore event for peerId
    App->>SM: onPeerRestored(peerId)
    SM->>CSA: onPeerRestored(peerId)
    CSA->>SGC: resetPeerSession(peerId)
    SGC->>SGC: delete session for peerId

    Note over SGC: Next send to peerId will<br/>auto-establish a new session<br/>via PreKeySignalMessage
```

---

## 14. File Encryption Flow

File attachments use symmetric AES-256-GCM encryption, independent of the
Signal Protocol sessions.

### 14.1 Encrypt (Sender)

```mermaid
sequenceDiagram
    participant App
    participant SM as SecureMessenger
    participant FES as FileEncryptionServiceImpl
    participant FC as FileCryptoService

    App->>SM: encryptFile(file, messageId)
    SM->>FES: encryptFile(file, messageId)
    FES->>FC: encryptFile(inputPath, outputPath)
    FC-->>FES: EncryptedFileResult (outputPath, key, iv, authTag)
    FES->>FES: serialize key material → opaque base64 string
    FES-->>SM: FileEncryptionResult (encryptedFile, opaqueKey)
    SM-->>App: FileEncryptionResult

    Note over App: Upload encryptedFile to server<br/>Include opaqueKey in message payload
```

### 14.2 Decrypt (Receiver)

```mermaid
sequenceDiagram
    participant App
    participant SM as SecureMessenger
    participant FES as FileEncryptionServiceImpl
    participant FC as FileCryptoService

    App->>SM: decryptFile(encryptedFile, outputPath, opaqueKey)
    SM->>FES: decryptFile(encryptedFile, outputPath, opaqueKey)
    FES->>FES: deserialize opaqueKey → (key, iv, authTag)
    FES->>FC: decryptFile(inputPath, outputPath, keyMaterial)
    FC-->>FES: decrypted file path
    FES-->>SM: File
    SM-->>App: File
```

---

## 15. Secure Channel Events

Optional UI-facing events emitted when the crypto layer detects session changes.
The app subscribes via `SecureMessenger.onSecureChannelEvent()`.

```mermaid
graph TB
    SGC["SignalCodec<br/>(signal_crypto)"] -->|"crypto events"| ES["CryptoEventStream"]
    ES -->|"PeerSecureChannelRefreshed"| CEA["CryptoEventAdapter"]
    ES -->|"PeerSecureChannelReset"| CEA
    CEA -->|"SecureChannelRefreshed"| SM["SecureMessenger"]
    CEA -->|"SecureChannelReset"| SM
    SM --> App["App UI<br/>(optional display)"]
```

| Event | Trigger | App Action |
|-------|---------|------------|
| `SecureChannelRefreshed(peerId)` | Peer sent a PreKeySignalMessage (re-established channel) | Informational — "Secure connection refreshed" |
| `SecureChannelReset(peerId)` | Server signaled peer re-registered / restored | Informational — "Secure connection reset" |

No app action is required — the transport layer handles session transitions
automatically.

---

## 16. Storage & Databases

`signal_secure_messenger` itself owns no database. It delegates persistence to
two injected stores — one from `comm_pipe` and one from `signal_crypto`. At
runtime these are **separate SQLite database files** with independent schemas,
opened by the app before `SecureMessengerFactory.create()` is called.

### 16.1 Database Landscape

```mermaid
graph TB
    subgraph app ["Application Layer"]
        DI["DI / Bootstrap"]
    end

    subgraph ssm ["signal_secure_messenger"]
        SMF["SecureMessengerFactory.create()"]
    end

    subgraph db1 ["CommPipe Event Database (SQLite)"]
        direction TB
        OE["cp_outbound_events"]
        IE["cp_inbound_events"]
        PE["cp_processed_events"]
    end

    subgraph db2 ["Signal Key Database (SQLite)"]
        direction TB
        CK["CypherKey"]
    end

    DI -->|"EventStoreSqlite.open(path)"| db1
    DI -->|"SignalKeyDatabase.open(path)"| db2
    DI -->|"eventStore"| SMF
    DI -->|"protocolStore (SqliteProtocolStore)"| SMF

    SMF -->|"CommPipe(store:)"| db1
    SMF -->|"SignalEncryptionService\nSignalDecryptionService\nSignalSessionService\nCryptoKeyManager"| db2
```

### 16.2 CommPipe Event Database

Managed by `EventStoreSqlite` from the `comm_pipe` package. Handles the outbound
send queue, inbound receive queue, and deduplication records.

**Schema version:** 4 (stored as SQLite `PRAGMA user_version`)

#### Tables

```mermaid
erDiagram
    cp_outbound_events {
        INTEGER id PK "AUTOINCREMENT"
        TEXT group_id "shared across recipients (default '')"
        TEXT event_id "UUIDv7"
        TEXT type "wireValue"
        TEXT recipient_registration_id
        TEXT encoded_payload "ciphertext after codec"
        INTEGER created_at "ms epoch"
        TEXT status "PENDING | SUBMITTED"
        INTEGER priority "0=low 1=normal 2=high (default 1)"
        INTEGER send_attempts "default 0"
        INTEGER sent_at "ms epoch, nullable"
        TEXT metadata_json "default '{}'"
    }

    cp_inbound_events {
        TEXT event_id PK
        TEXT event_name "wireValue"
        TEXT raw_data "opaque ciphertext payload"
        TEXT sender_registration_id
        INTEGER timestamp "ms epoch"
        TEXT status "PENDING | ACKED | PROCESSING | PROCESSED | FAILED"
        INTEGER is_busy "0 or 1 (default 0)"
    }

    cp_processed_events {
        TEXT event_uuid PK
        INTEGER recorded_at "ms epoch"
    }
```

#### Indexes

| Table | Index | Columns | Purpose |
|-------|-------|---------|---------|
| `cp_outbound_events` | `idx_cp_outbound_ready` | `status, type, created_at, sent_at` | Batch dequeue query |
| `cp_outbound_events` | `idx_cp_outbound_event_id` | `event_id` | Lookup by event ID |
| `cp_inbound_events` | `idx_cp_inbound_pending` | `status, timestamp` | Pending queue scan |
| `cp_processed_events` | `idx_cp_processed_recorded_at` | `recorded_at` | Dedup eviction cutoff query |

#### Schema Migrations

| Version | Migration | Changes |
|---------|-----------|---------|
| v1 | (initial) | 3 base tables created |
| v2 | v1 → v2 | Added `priority` and `metadata_json` columns to outbound; created indexes |
| v3 | v2 → v3 | Added `idx_cp_processed_recorded_at` index for dedup eviction |
| v4 | v3 → v4 | Added `group_id` column to outbound for multi-recipient fanout |

Fresh databases skip v1 and create the v2 schema directly, then apply v3 and v4
migrations. Schema version is persisted as `PRAGMA user_version`.

#### Table Roles

| Table | Read By | Written By | Lifecycle |
|-------|---------|------------|-----------|
| `cp_outbound_events` | `Batcher`, `StatusTracker` | `OutboundPipe.enqueue()` | Row created on `send()`, deleted on `delivered` / `deliveredNoAck` |
| `cp_inbound_events` | `InboundPipe` (queue processing) | `InboundPipe` (on receive) | Row created on WebSocket event, deleted after `markProcessed` / `markFailed` |
| `cp_processed_events` | `DedupTracker.isDuplicate()` | `DedupTracker.record()` | Row created at receive time, evicted periodically (default 1h) |

#### Opening

```dart
final EventStoreSqlite store = await EventStoreSqlite.open(
  dbPath: '/path/to/comm_pipe.sqlite',
  clock: SystemClock(),
  onLog: (level, message) { /* optional */ },
);
```

Uses `package:sqlite3` (synchronous FFI binding).

### 16.3 Signal Key Database

Managed by `SignalKeyDatabase` from the `signal_crypto` package. Stores all
Signal Protocol key material — identity keys, sessions, pre-keys, signed
pre-keys, and group Sender Keys — in a single table with a type discriminator.

**Schema:** Single `CREATE TABLE IF NOT EXISTS` — no versioned migrations.

#### Table

```mermaid
erDiagram
    CypherKey {
        TEXT id "part of composite PK"
        TEXT type "IDENTITY | SESSION | PRE_KEY | SIGNED_PRE_KEY | SENDER_KEY"
        BLOB key "serialized key material"
    }
```

```sql
CREATE TABLE IF NOT EXISTS CypherKey (
  id    TEXT NOT NULL,
  type  TEXT NOT NULL,
  key   BLOB NOT NULL,
  PRIMARY KEY (id, type)
)
```

#### Key Type Discriminator

The `type` column determines what the `id` and `key` columns represent. Every
`id` is a **string** — what that string holds depends on `type`:

| `type` | `id` Value | `key` Content | Store Implementation |
|--------|-----------|---------------|---------------------|
| `IDENTITY` | Local: the literal `'__local__'`; Remote: `address.getName()` (the peer's registration ID) | Serialized `IdentityKeyPair` (local) or `IdentityKey` (remote) | `SqliteIdentityKeyStore` |
| `SESSION` | `address.getName()` (the peer's registration ID) | Serialized `SessionRecord` | `SqliteSessionStore` |
| `PRE_KEY` | `preKeyId.toString()` | Serialized `PreKeyRecord` | `SqlitePreKeyStore` |
| `SIGNED_PRE_KEY` | `signedPreKeyId.toString()` | Serialized `SignedPreKeyRecord` | `SqliteSignedPreKeyStore` |
| `SENDER_KEY` | `senderKeyName.serialize()` — literally `'<groupId>::<senderRegistrationId>::<deviceId>'` (double-colon separated) | Serialized `SenderKeyRecord` | `SqliteSenderKeyStore` |

#### Address-to-ID Mapping

There is no hashing: sessions and remote identity keys are keyed by the peer's
registration ID **verbatim** (the hex wallet-address string that also travels on
the wire as `recipient_registration_id` / `sender_registration_id`), and the
local identity pair by the well-known sentinel `'__local__'`. A row is therefore
greppable and directly traceable to a peer.

> **Legacy note.** The old schema lived in the *app* database and keyed these
> rows by `CRC32(utf8(registrationId))` in an `INTEGER` column. That table was
> renamed to `_LegacyCypherKey` by app-DB migration 54→55; the one-shot
> `SignalKeysMigrator`
> (`lib/services/initializers/signal_keys_migrator.dart`) lifts its rows into
> this database, re-keying each hash back to the registration-ID string, then
> drops it. `signal_crypto/lib/src/persistence/crc32.dart` is what remains of
> that scheme — nothing on the read/write path keys a row through it any more.

> **Do not confuse the two "registration IDs".** The `id` column holds the
> registration ID as a **string**. Separately, libsignal requires a **numeric**
> `localRegistrationId`, and the host still derives that one as
> `CRC32(utf8(registrationId))` — see `lib/util/signal_numeric_registration_id.dart`,
> which `SecureMessengerModule` hands to `SqliteProtocolStore`. The surviving
> CRC32 belongs to that derivation, not to row keys.

#### Store Architecture

```mermaid
graph TB
    subgraph stores ["SignalProtocolStore (abstract)"]
        SPS["SqliteProtocolStore"]
    end

    subgraph individual ["Individual SQLite Stores"]
        IKS["SqliteIdentityKeyStore<br/>(IDENTITY rows)"]
        SS["SqliteSessionStore<br/>(SESSION rows)"]
        PKS["SqlitePreKeyStore<br/>(PRE_KEY rows)"]
        SPKS["SqliteSignedPreKeyStore<br/>(SIGNED_PRE_KEY rows)"]
    end

    subgraph group ["Group Sender Keys (separate — NOT part of SignalProtocolStore)"]
        SKS["SqliteSenderKeyStore<br/>(SENDER_KEY rows)"]
    end

    subgraph dao ["Data Access"]
        DAO["CypherKeyDao"]
    end

    subgraph db ["SQLite"]
        CK["CypherKey table"]
    end

    SPS --> IKS
    SPS --> SS
    SPS --> PKS
    SPS --> SPKS

    IKS --> DAO
    SS --> DAO
    PKS --> DAO
    SPKS --> DAO
    SKS --> DAO

    DAO --> CK
```

All five store implementations delegate to a shared `CypherKeyDao` instance.
The DAO provides generic CRUD on the `CypherKey` table — `INSERT OR REPLACE`,
select by `(id, type)`, select by `type`, delete by `(id, type)`, a
`COUNT(*)` of unconsumed one-time pre-keys, and
`MAX(CAST(id AS INTEGER))` for the last pre-key ID. That cast is load-bearing:
`id` is `TEXT`, so an uncast `MAX` would order pre-key IDs lexicographically
(`'9' > '10'`) and hand back the wrong next ID.

`SqliteSenderKeyStore` shares the table and the DAO but is **not** reachable
through `SignalProtocolStore` — it is passed to the factory as its own
`senderKeyStore` argument (see §16.4). It is optional: omit it and the factory
builds no `GroupEncryptionService` / `GroupDecryptionService` / `SkdmService`,
so the group Sender-Key path (PRD-154) is simply unavailable.

#### Store Interface Hierarchy

| Abstract Class | Extends | Methods |
|---------------|---------|---------|
| `SignalIdentityKeyStore` | `IdentityKeyStore` (libsignal) | `getIdentityKeyPair`, `getLocalRegistrationId`, `saveIdentity`, `isTrustedIdentity`, `getIdentity` |
| `SignalSessionStore` | `SessionStore` (libsignal) | `loadSession`, `storeSession`, `containsSession`, `deleteSession`, `deleteAllSessions`, `getSubDeviceSessions` |
| `SignalPreKeyStore` | `PreKeyStore` (libsignal) | `loadPreKey`, `storePreKey`, `containsPreKey`, `removePreKey` |
| `SignalSignedPreKeyStore` | `SignedPreKeyStore` (libsignal) | `loadSignedPreKey`, `loadSignedPreKeys`, `storeSignedPreKey`, `containsSignedPreKey`, `removeSignedPreKey` |
| `SignalProtocolStore` | All four above | `setLocalIdentityKeyPair` (additional) |
| `SignalSenderKeyStore` | `SenderKeyStore` (libsignal) — **standalone**, outside `SignalProtocolStore` | `storeSenderKey`, `loadSenderKey`, `containsSenderKey`, `deleteSenderKey` |

#### Opening

```dart
final SignalKeyDatabase db = await SignalKeyDatabase.open(
  '/path/to/signal_keys.db',
  onLog: (level, message) { /* optional */ },
);

// `localRegistrationId` is an INT, and is NOT the hex registration-ID string
// that keys the rows above — it is the numeric id libsignal requires, derived
// from that string (see the "two registration IDs" note above).
final int localRegistrationId = signalNumericRegistrationId(registrationId);

final SqliteProtocolStore protocolStore = SqliteProtocolStore(
  dao: db.dao,
  localRegistrationId: localRegistrationId,
);

// Optional — required only for the group Sender-Key path (PRD-154).
final SqliteSenderKeyStore senderKeyStore = SqliteSenderKeyStore(dao: db.dao);
```

Uses `package:sqlite_async` (async wrapper over `sqlite3`).

#### In-Memory Alternative (Testing)

For tests and CLI tools, `InMemoryProtocolStore` from `signal_crypto/testing.dart`
provides the same interface without SQLite:

```dart
final InMemoryProtocolStore protocolStore = InMemoryProtocolStore(
  identityKeyPair: keyGen.generateIdentityKeyPair(),
  localAddressId: 0,
);
```

### 16.4 How Stores Are Injected

```mermaid
sequenceDiagram
    participant App as App / Bootstrap
    participant ESQL as EventStoreSqlite
    participant SKDB as SignalKeyDatabase
    participant SPS as SqliteProtocolStore
    participant SKS as SqliteSenderKeyStore
    participant SMF as SecureMessengerFactory

    App->>ESQL: EventStoreSqlite.open(dbPath, clock)
    ESQL-->>App: eventStore

    App->>SKDB: SignalKeyDatabase.open(dbPath)
    SKDB-->>App: signalDb
    App->>SPS: SqliteProtocolStore(dao: signalDb.dao, localRegistrationId: int)
    SPS-->>App: protocolStore
    App->>SKS: SqliteSenderKeyStore(dao: signalDb.dao)
    SKS-->>App: senderKeyStore

    App->>SMF: create(eventStore: …, protocolStore: …, senderKeyStore: … optional, …)
    SMF-->>App: SecureMessenger
```

The factory wires these stores internally:

| Store | Used By (inside factory) | Purpose |
|-------|-------------------------|---------|
| `eventStore` | `CommPipe(store:)` | Outbound queue, inbound queue, dedup |
| `protocolStore` | `SignalEncryptionService` | Encrypt with sender's identity + session |
| `protocolStore` | `SignalDecryptionService` | Decrypt with recipient's identity + session |
| `protocolStore` | `SignalSessionService` | Session health checks |
| `protocolStore` | `SignalCryptoKeyManager` | Key generation, commit, pre-key management |
| `senderKeyStore` | `GroupEncryptionService`, `GroupDecryptionService`, `SkdmService` | Group Sender Keys (PRD-154). Optional — when null, those three services are not built |

### 16.5 Database File Summary

| Database | Package | SQLite Library | Tables | Schema Versioning | Typical Path |
|----------|---------|---------------|--------|-------------------|-------------|
| CommPipe Event DB | `comm_pipe` | `package:sqlite3` (sync FFI) | `cp_outbound_events`, `cp_inbound_events`, `cp_processed_events` | `PRAGMA user_version` (v1–v4) | `comm_pipe_events.db` |
| Signal Key DB | `signal_crypto` | `package:sqlite_async` (async) | `CypherKey` (identity / session / pre-key / signed pre-key / sender key rows) | `CREATE IF NOT EXISTS` (single step) | `signal_keys.db` |

Both filenames gain an account suffix once multi-account is in play
(`comm_pipe_events_<id>.db`, `signal_keys_<id>.db`) — see `AccountPaths`.

---

## 17. Logging Architecture

Logging follows the same explicit-callback pattern used by CommPipe transports.
Nothing logs by default — the caller injects log functions.

### 17.1 Log Channels

| Channel | Callback | Source |
|---------|----------|--------|
| Crypto | `SecureMessengerConfig.logConfig` crypto slots (`LogFn`) | SignalCodec, CryptoKeyManager, all adapters, FileCryptoService |
| CommPipe Inbound | `SecureMessengerConfig.logConfig.commPipeInbound` | InboundPipe, DedupTracker |
| CommPipe Transport (rx) | Transport `onLog` (passed directly to transport constructors) | PusherProtocolInboundTransport |
| CommPipe Transport (tx) | Transport `onLog` (passed directly to transport constructors) | HttpBatchOutboundTransport |

### 17.2 Log Levels

All layers share pipe_log's `LogLevel` tiers:

| Level | Included when max is |
|-------|---------------------|
| `error` | error, warning, info, debug |
| `warn` | warning, info, debug |
| `info` | info, debug |
| `debug` | debug only |

### 17.3 Default Console Helpers

One helper is provided for CLI and development use:

- `defaultConsoleLogConfig(logTag: ..., cryptoMaxLevel: ..., commPipeMaxLevel: ...)`
  — returns a `SecureMessengerLogConfig` with every component slot wired to
  stdout, formatted as `[logTag][component][level] message`

It uses `stdoutWritelnLong()` which splits output at 12,000 chars to prevent
terminal truncation.

---

## 18. HTTP Utilities

The package includes two self-contained HTTP clients using `dart:io`'s
`HttpClient` directly — no Dio, Retrofit, or app-layer dependencies.

### 18.1 PreKeyHttpClient

| Method | Endpoint | Purpose |
|--------|----------|---------|
| `fetchPreKeys(peerId)` | `GET {base}/v3/user/{peerId}/prekey` | Fetch peer's pre-key bundle |
| `uploadPreKeys(batch)` | `POST {base}/v3/user/prekeys` | Upload generated pre-key batch |

Supports Bearer auth (via injected token provider) and optional mTLS via
`SecurityContext`.

### 18.2 RegistrationHttpClient

| Method | Endpoint | Purpose |
|--------|----------|---------|
| `register(...)` | `POST {base}/v3/restore/challenge` → `POST {base}/v3/restore` | Enrol a user (creates an unknown address); signs via `RestoreChallengeSigner` (PRD-317) |

Handles the field name translation from adapter format to server format
internally. Includes User-Agent and mTLS secret headers.

Both clients are designed for use by CLI tools and integration tests. In the
Flutter app, the existing Retrofit/Dio-based API client typically performs these
HTTP calls, passing the results to `SecureMessenger` via the injected callbacks.

---

## 19. CLI Tool (secure_comm)

`tools/secure_comm.dart` is a standalone CLI tool that exercises the full
`SecureMessenger` pipeline end-to-end against a live server.

### 19.1 Bootstrap Sequence

`SecSendBootstrap.run()` performs a complete user lifecycle:

```
1. Generate wallet (WalletRegistrationUtil)
2. Create in-memory Signal Protocol store
3. Create PreKeyHttpClient + RegistrationHttpClient
4. Create Pusher inbound + HTTP batch outbound transports
5. Open SQLite event store
6. Create SecureMessenger via SecureMessengerFactory.create()
7. generateRegistrationFields() → crypto fields
8. RegistrationHttpClient.register() → accessToken, username
9. Update auth state with obtained token
10. onRegistrationConfirmed() → persist keys
11. Return SecSendSession (messenger + resources)
```

### 19.2 Operating Modes

| Mode | Trigger | Behavior |
|------|---------|----------|
| **Sender** | `--address=<recipient>` | Sends up to 10 numbered messages (`"<msg> 1"` … `"<msg> 10"`) with 5s intervals |
| **Receive-only** | No `--address` | Listens for messages; auto-replies `"Hello test"` to each direct/user message |

### 19.3 Usage

```bash
cd packages/signal_secure_messenger

# Receive-only mode (register + listen + auto-reply)
dart run tools/secure_comm.dart

# Sender mode (register + send burst + listen)
dart run tools/secure_comm.dart --address=<recipient_wallet_address>

# With verbose logging
dart run tools/secure_comm.dart --verbose

# Custom server
dart run tools/secure_comm.dart --base-url=https://custom.server/api
```

---

## 20. Testing

### 20.1 Test Structure

Tests use `package:test` (not `flutter_test`).

| Test File | Coverage |
|-----------|----------|
| `test/scaffold_test.dart` | Barrel export resolution (all public types reachable) |
| `test/adapters/crypto_registration_adapter_test.dart` | Registration two-phase flow |
| `test/adapters/crypto_prekey_adapter_test.dart` | Pre-key replenishment lifecycle |
| `test/adapters/crypto_session_adapter_test.dart` | Peer session reset delegation |
| `test/adapters/crypto_event_adapter_test.dart` | Crypto → SecureChannelEvent bridge |
| `test/adapters/api_prekey_provider_test.dart` | PreKeyProvider delegation |
| `test/adapters/file_encryption_service_impl_test.dart` | File encrypt/decrypt + key serialization |
| `test/types/file_encryption_result_test.dart` | FileEncryptionResult construction |
| `test/types/secure_channel_event_test.dart` | SecureChannelEvent type checks |

### 20.2 Testing the App Layer

The app mocks `SecureMessenger` — one interface to stub. No crypto mocking,
no transport mocking, no codec mocking.

```dart
// App test setup
final mockMessenger = MockSecureMessenger();
when(mockMessenger.send(...)).thenReturn(...);
when(mockMessenger.on(channel)).thenReturn(Stream.empty());
```

### 20.3 Running Tests

```bash
cd packages/signal_secure_messenger && dart test
```

---

## 21. Directory Layout

```
lib/
├── signal_secure_messenger.dart               # Public API barrel
├── testing.dart                               # Test helpers barrel
└── src/
    ├── secure_messenger.dart                  # SecureMessenger abstract interface
    ├── secure_messenger_impl.dart             # SecureMessengerImpl — composed facade
    ├── secure_messenger_factory.dart          # SecureMessengerFactory — builder
    ├── adapters/
    │   ├── signal_event_codec.dart            # SignalEventCodec — EventCodec → SignalCodec bridge
    │   ├── crypto_registration_adapter.dart   # Registration key generation + commit
    │   ├── crypto_prekey_adapter.dart         # Pre-key replenishment lifecycle
    │   ├── crypto_session_adapter.dart        # Peer session reset
    │   ├── crypto_event_adapter.dart          # CryptoEvent → SecureChannelEvent bridge
    │   ├── api_prekey_provider.dart           # PreKeyProvider → app HTTP callback bridge
    │   └── file_encryption_service_impl.dart  # File encrypt/decrypt with key serialization
    ├── logging/
    │   ├── messenger_console_log.dart         # Default console log formatters + level filter
    │   └── stdout_long_write.dart             # Long-line stdout helper (12k char split)
    ├── types/
    │   ├── file_encryption_result.dart        # FileEncryptionResult (encryptedFile + opaqueKey)
    │   ├── secure_channel_event.dart          # Sealed: SecureChannelRefreshed, SecureChannelReset
    │   └── secure_messenger_config.dart       # SecureMessengerConfig (batch, logging)
    └── utils/
        ├── pre_key_http_client.dart           # Standalone HTTP client for pre-key operations
        └── registration_http_client.dart      # Standalone HTTP client for user registration

tools/
├── secure_comm.dart                           # CLI tool — full E2E secure messaging
└── utils/
    ├── sec_bootstrap.dart                     # Bootstrap: register + build SecureMessenger
    └── sec_config.dart                        # CLI arg parsing + dev defaults

test/
├── scaffold_test.dart                         # Barrel export resolution
├── adapters/
│   ├── crypto_registration_adapter_test.dart
│   ├── crypto_prekey_adapter_test.dart
│   ├── crypto_session_adapter_test.dart
│   ├── crypto_event_adapter_test.dart
│   ├── api_prekey_provider_test.dart
│   └── file_encryption_service_impl_test.dart
└── types/
    ├── file_encryption_result_test.dart
    └── secure_channel_event_test.dart
```

---

## PRD Lineage

- **PRD-178** — This scaffold (package structure, interface, types, stubs)
- **PRD-26** — Implementation (SecureMessengerImpl, adapters, SignalCodec)
- **PRD-23** — App integration (rewire app to use SecureMessenger)
