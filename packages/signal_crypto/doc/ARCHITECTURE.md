# signal_crypto — Architecture

## Overview

`signal_crypto` is a pure-Dart package that encapsulates all Signal Protocol
cryptographic operations for the ARX Messenger application. It is
transport-agnostic and has **no Flutter dependency**.

## Layer Diagram

```
┌────────────────────────────────────────────────┐
│                Application Layer               │
│  (Flutter app — imports signal_crypto barrel)   │
└────────────────────────┬───────────────────────┘
                         │
┌────────────────────────▼───────────────────────┐
│              signal_crypto (this package)       │
│                                                │
│  ┌──────────────┐  ┌────────────────────────┐  │
│  │  store/       │  │  protocol/ (PRD-20)    │  │
│  │  (interfaces) │  │  Session encrypt/      │  │
│  │               │  │  decrypt, codec        │  │
│  └──────────────┘  └────────────────────────┘  │
│                                                │
│  ┌──────────────┐  ┌────────────────────────┐  │
│  │  keys/        │  │  file_crypto/ (PRD-24) │  │
│  │  (PRD-22)     │  │  Symmetric file        │  │
│  │  Key gen,     │  │  encryption             │  │
│  │  bundles      │  │                         │  │
│  └──────────────┘  └────────────────────────┘  │
│                                                │
│  ┌──────────────┐  ┌────────────────────────┐  │
│  │  constants    │  │  store_testing/        │  │
│  │              │  │  In-memory stores for   │  │
│  │              │  │  unit tests             │  │
│  └──────────────┘  └────────────────────────┘  │
└────────────────────────────────────────────────┘
                         │
┌────────────────────────▼───────────────────────┐
│  arx_signal_rust (libsignal v0.74.1, Rust)     │
│  (Signal Protocol primitives — sole dep)       │
└────────────────────────────────────────────────┘
```

## Directory Structure

```
lib/
├── signal_crypto.dart          Public barrel export
├── testing.dart                Test-only barrel (in-memory stores)
└── src/
    ├── constants.dart          Protocol constants
    ├── store/                  Abstract store interfaces
    │   ├── signal_identity_key_store.dart
    │   ├── signal_pre_key_store.dart
    │   ├── signal_signed_pre_key_store.dart
    │   ├── signal_session_store.dart
    │   └── signal_protocol_store.dart
    ├── store_testing/          In-memory implementations
    │   ├── in_memory_identity_key_store.dart
    │   ├── in_memory_pre_key_store.dart
    │   ├── in_memory_signed_pre_key_store.dart
    │   ├── in_memory_session_store.dart
    │   └── in_memory_protocol_store.dart
    ├── protocol/               (PRD-20 — session encrypt/decrypt)
    ├── keys/                   (PRD-22 — key generation & bundles)
    └── file_crypto/            (PRD-24 — symmetric file encryption)
```

## Design Principles

1. **Pure Dart** — no Flutter dependency, testable without a device.
2. **Single protocol dependency** — `arx_signal_rust` (libsignal v0.74.1 through
   flutter_rust_bridge). The value types (`SignalProtocolAddress`, `IdentityKey`,
   `PreKeyRecord`, ...) are this package's own, in `package:signal_crypto/signal_types.dart`.
3. **Interface-first** — abstract stores allow SQLite-backed app
   implementations and in-memory test doubles.
4. **Future-proof** — the interface layer allows changing the engine without
   changing consumers.
5. **Placeholder directories** — `protocol/`, `keys/`, `file_crypto/`
   are populated by subsequent PRDs (20, 22, 24).

## Legacy key migration (AM-3220)

Native `SignalKeyDatabase` schema version 1 adds a completion receipt outside
`CypherKey`. The host migrator copies a legacy snapshot only into an empty
unreceipted destination, commits keys and receipt together, then cleans up the
source. See [the migration and recovery contract](LEGACY_KEY_MIGRATION.md) for
ownership, crash recovery, ambiguous legacy data, and rollback restrictions.

## Durable identity decisions (AM-3208 / PRD-298 R1)

`SignalKeyDatabase.identityChanges` is the native SQLite persistence foundation
for explicit approval of changed device identities. It is **not yet connected
to live encryption, decryption, recovery, or approval UI**; existing automatic
acceptance paths remain tracked by AM-3192. This addition alone does not enforce
blocking or establish Signal security parity.

An observation keeps the pinned identity and session intact and stores a pending
decision in the same account database's `CypherKey` table using the
`IDENTITY_DECISION` discriminator. Version 1 records contain only the local,
trusted, and candidate public identity keys, peer ID, status, and a random revision.
Peer IDs must be the exact device-qualified names already used for identity and
session rows. Account isolation depends on separate account databases, with the
local identity public key additionally binding each decision to its generation.

Callers must display an immutable `IdentityChange` snapshot, then pass that
original snapshot to `accept` or `reject`. Both compare every field with the
stored decision and recheck the current local identity and trusted peer pin.
Stale decisions return false and must trigger fresh user review. Duplicate
observations preserve rejections; a different candidate creates a new revision.
Reconsidering a rejection requires displaying its current rejected snapshot.
Unknown or corrupt records throw a redacted error and must block processing.
Storage errors retain SQLite's numeric result code with a generic message;
SQL statements and parameters are removed to avoid exposing peer addresses.

Acceptance replaces the pinned key and deletes that device's session and
decision in one SQLite write transaction. Rollback preserves all three. Other
devices, local keys and prekeys are unchanged; retired `SENDER_KEY` rows are left in place. Account/key
wipes remove decisions through the existing `CypherKeyDao.deleteAll` boundary.

**Local operation coordination (AM-3210):** encrypt/decrypt, session build,
inbound prekey processing, session/identity removal, and native/browser decision
observation/accept/reject acquire the same isolate-local mutex. The key is the
exact persisted peer name, without Signal's numeric device ID: SQLite aliases
those numeric IDs, while installation tokens already distinguish device names.
Equal names in different account stores conservatively serialize; data remains
in separate databases. The non-reentrant lock is acquired by public APIs, never
by their callers or raw store methods; do not invoke another locking API from
inside a held operation. Prekey network fetch stays outside the lock.

A repair builds from the fetched bundle without deleting the current session
first. Libsignal checks trust/signature before writing and archives the previous
session on successful replacement. A fetch, trust, or signature refusal leaves
the previous session and identity intact and emits no reset event. Successful
replacement emits a reset after completion. Session-plus-identity removal uses
one local critical section, but is not a multi-write database transaction.

**Browser decision storage (AM-3212):** `CommonSqliteIdentityChangeStore`
uses `sqlite3/common.dart` and is exported by `signal_crypto_messaging.dart`.
Native and browser stores share record encoding, public-key validation, and
exact snapshot comparisons. Browser SQL transactions execute synchronously,
then await a required durability barrier while retaining the peer lock.
`WebSignalProtocolStore.identityChanges` supplies its existing `afterWrite`
barrier; accessing it without that callback throws. The host must supply
`WebStorage.flush`, retain the exclusive namespace Web Lock, and stop protocol
traffic when storage fails.

An observation, acceptance, or rejection returns only after persistence is
confirmed. A flush failure throws a fixed `IdentityChangePersistenceException`
and permanently disables decisions on that instance, including reads. The SQL
transaction already committed in memory: persistence is uncertain, so callers
must end the failing storage session and reopen/re-read before asking for a new
decision. Do not treat the exception as a rollback or blindly retry an approval.
The host's existing fail-stop latch applies to the rest of the protocol stores;
this class alone does not guard raw writes or other instances/contexts. SQL
failures roll back and redact diagnostics; they do not poison a healthy store.
Real-browser tests inspect IndexedDB before close and after reopen, while VM
tests cover stale decisions, rejection, isolation, transaction rollback and
failed durability. ARX Web's existing dev-storage limits remain unchanged.

**Remaining integration prerequisites:** this mutex does not coordinate another
Dart isolate, native extension/process, or raw store/cipher caller. The whole
cipher/decision/reset operation still needs coordination across those contexts;
a decision transaction alone cannot stop a foreign in-flight cipher writing
later. SessionBuilder's multi-write sequence is not made crash-atomic by this
change. Foreground automatic identity replacement/removal still needs replacement.

Activation must invalidate verification state, retain/retry blocked envelopes,
provide explicit approval UI, and implement equivalent browser/native-extension
protocol enforcement. Do not treat a missing decision as authorization for TOFU after a
reset. The browser barrel does not export the native SQLite decision store.

The extra discriminator needs no DDL migration and existing stores query their
own types. Reverting this inactive foundation does not require deleting rows;
once blocking is enabled, reverting to an automatically accepting client is
**not** a safe security rollback.

### Notification preview policy (AM-3216)

Dart `LightweightSecureMessengerImpl` opts out of the decryption service's legacy
identity-rotation recovery using `allowIdentityRotation: false`. Swift
`SignalDecodePipeline` likewise returns no preview on an untrusted identity.
Neither path may overwrite even its discardable overlay pin or delete its
session to retry a replacement-key message. The existing generic notification
fallback leaves encrypted-event processing to the foreground. First-use trust
and matching-identity previews remain available; this does not establish
verified identity or enforce pending/rejected decisions across every path.

An untrusted-identity exception retains that classification even when a session
exists, so it cannot be promoted into a ratchet-repair failure. Foreground
rotation remains the default until durable blocking, user approval and retry
are integrated. Cross-context read snapshots, writer coordination and account
lifecycle races remain separate work.
The Swift change requires a native store release.

### Peer lifecycle resets preserve trust (AM-3218)

`SignalCodec.resetPeerSession` (contact restore) and `removeSession` (removed
sibling device) discard only the affected session under the existing peer lock.
They retain the pinned identity and pending/rejected decision, including when
repeated or when no session remains. A server-authenticated lifecycle event is
not proof of key continuity and must not turn an established peer into TOFU.
Restore emits its reset event only after deletion succeeds; device-session
removal stays quiet. Native SQLite and browser/WASM reopen tests preserve the
pin, rejection and unrelated sibling state; a deletion failure emits no success.

This is not cryptographic device revocation. The public pin remains in the
account store until explicit erasure/account wipe, so reusing a device address
still encounters its old pin. Low-level erasure APIs remain available for
lifecycle operations and must not be used as an approval bypass. Legacy
foreground automatic acceptance in decrypt/build, cross-context writer races,
approval/verification UI and durable blocked-envelope retry remain under AM-3192.

## Original package roadmap

| PRD | Directory | Purpose |
|-----|-----------|---------|
| 19 (this) | `store/`, `store_testing/`, `constants.dart` | Package scaffold & core abstractions |
| 20 | `protocol/` | Session encrypt / decrypt, Signal codec |
| 22 | `keys/` | Key generation, pre-key bundles |
| 24 | `file_crypto/` | Symmetric file encryption |
| 26 | *(separate package)* | Opaque crypto facade |
