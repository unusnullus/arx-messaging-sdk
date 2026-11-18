# Native pairwise operation transactions (AM-3224)

Native `SignalEncryptionService`, `SignalDecryptionService`, and
`SignalSessionService` execute each complete operation in one SQLite write
transaction when backed by `SqliteProtocolStore`. This closes the gap where a
cipher loaded a session before another isolate approved a changed identity or
reset the session, then wrote stale state after that decision.

## Operation boundary

1. Acquire the existing isolate-local peer mutex, keyed by persisted peer name.
2. Acquire the SQLite writer and begin the transaction before the first read.
3. Run session lookup, identity checks, ratchet changes, identity/session writes,
   and one-time prekey consumption on that transaction's connection.
4. Commit before returning ciphertext/plaintext or a refreshed-channel event.
   On an exception or failed commit, roll back the whole operation.
5. Release the writer and peer mutex. A decision can now read the committed
   state and atomically replace the pin and invalidate the final session.

The native decision store already uses transactions on this same file. SQLite
coordinates independent connections in different Dart isolates/processes; the
Dart mutex alone does not. Competing writers either acquire the lock after the
operation or fail with SQLite BUSY according to the existing 5,000 ms `SignalKeyOpenFactory` busy timeout. No
partial result escapes on BUSY. Retrying means invoking the whole operation
again with the original input, never replaying individual writes. This change
does not add an automatic retry loop or alter existing SQLite durability pragmas.

`TransactionalProtocolStore` is an optional capability. The native aggregate
store delegates to `CypherKeyDao.runTransaction`. A DAO-specific Dart Zone
binds every awaited DAO access to the acquired writer. It retains the original
store instance (including decorators) and cannot redirect a different account's
DAO. Nested transactions on the same DAO and access from an escaped async
continuation after callback completion throw. SQLite errors are sanitized at
the DAO boundary, before protocol logging, retaining only numeric error codes
and a generic message.

Decrypt failure events are emitted after rollback, and refreshed events after
commit. A storage exception cannot be promoted to a ratchet desynchronization
using a session written by the failed transaction. This prevents a storage
failure from requesting destructive session healing.

## Writer inventory and limits

| Entry point | Coordination |
| --- | --- |
| Pairwise encrypt/decrypt services | One transaction for the entire libsignal operation, including both parse paths and the legacy identity-rotation retry. |
| Session build / inbound prekey processing / delete / identity removal | One transaction per public operation; session + explicit identity deletion are atomic. |
| Native identity observe / accept / reject | Existing decision transaction shares the same SQLite writer boundary. Do not call it inside a protocol callback. |
| `SignalCodec`, `SignalCryptoSessionManager`, native secure-messenger DI | Delegate pairwise work to those services. Remote prekey fetch happens before the session operation. |
| Key registration / replenishment (`SignalCryptoKeyManager`) | Each DAO statement obeys SQLite's writer lock and cannot interleave inside a cipher transaction. Whole registration, batch allocation/upload/commit, collision handling, and cross-isolate replenishment ownership are separate lifecycle work. |
| Account wipe (`dao.deleteAll`) | One SQL statement, serialized with transactions. Stop admission before teardown; this is not an account-generation fence against future operations. |
| Legacy key migration (AM-3220) | Separate bootstrap transaction, before live services start. Its lock order is app database then Signal database. |
| Group sender-key operations | Share the file's statement-level writer lock; whole group operations and identity-to-group-key binding are outside this pairwise slice. |
| Dart notification previews / Swift NSE | Read-only overlays or read-only stores; they do not persist ratchets, consume prekeys, or approve identities. |
| Browser / in-memory stores | Existing behavior; no native capability. Browser cross-context transactions remain separate work. |
| Raw exported stores / cipher and builder factories | No whole-operation guarantee unless explicitly wrapped. Repository production native pairwise callers use the services above; browser diagnostics and tests use raw factories. |

This is a storage prerequisite, not activation of the foreground identity-change
policy. Legacy auto-accept remains possible on a later, newly started operation.
Blocking, user approval/verification, encrypted retry backlog, browser
coordination, and group identity binding must land before claiming complete
identity-change protection. It does not establish Signal security parity.

## Lock order and lifecycle

Acquire the peer mutex before the Signal writer; never acquire a peer mutex,
start another public cipher/session operation, acquire another database, invoke
a decision API, or do network I/O from a protocol transaction callback. Await
all store work. Callbacks are internal protocol work, not an extension point for
host/UI orchestration. Migration's app-DB → Signal-DB order must never be
reversed by a runtime callback.

SQLite serializes all writes on one account file, even for unrelated peers.
Different account files remain independent, except the existing isolate-local
mutex conservatively serializes identical peer names across accounts. The
critical section now includes local cryptographic computation, so heavy bursts
can increase contention and BUSY failures. It contains no remote fetch, upload,
user interaction, or unbounded retry. Device latency and iOS suspend behavior
under a sustained backlog still need release testing on standard Android,
Graphene, and iOS. Run the signed standard/Graphene artifact workflow and
device messaging checks for release acceptance; focused Graphene runtime tests
exercise both shared service paths here without building release APKs.

`close` waits for an admitted transaction to finish; its scoped writer remains
usable until completion. Suspend checkpoint/configuration work queues behind
an active writer. Callers must stop accepting new work before close/quiesce;
this PR does not add cancellation or lifecycle admission fencing. Never call
close/quiesce from inside an operation. WAL handles and suspend policy retain
the existing PRD-283 constraints.

## Evidence

`test/protocol/session_operation_serialization_test.dart` uses actual libsignal
sessions and native SQLite, including a separate Dart isolate with its own DB
pool. Explicit barriers pause after the session load; a zero busy timeout makes
contention deterministic without elapsed-time assertions. It covers approval,
reset, deletion, concurrent first use, single prekey consumption, duplicate
handling, statement and deferred-COMMIT failures, rollback of legacy rotation,
redacted errors, retry, independent account progress, escaped scopes, nested
transactions, and close/reopen. It also retains the same-isolate reset/decision
and trust-preservation tests. Deferred foreign-key failures prove that output
is withheld even when libsignal already returned a successful result.

No schema, wire format, cryptographic primitive, import dependency, or generated
file changes are required. Reverting removes the transaction protection and
reintroduces the race; keep dependent approval/blocking activation disabled if
rolling back. Do not weaken tests, timeouts, or review gates to ship this change.
