# Browser Signal storage coordination

AM-3227 is the first storage prerequisite for AM-3226. It serializes individual
storage operations and shutdown. It does **not** make a complete browser cipher,
session build or reset transactional. WebSignalProtocolStore still implements
the plain protocol store, without TransactionalProtocolStore.

## Boundary and ordering

CommonSqliteOperationQueue is shared by exact CommonDatabase object identity.
Every WebCypherKeyDao read, write and prekey batch, and every
CommonSqliteIdentityChangeStore read or decision, enters that queue. A write
retains its slot through the existing afterWrite barrier. A queued read cannot
observe a previous participating write before its barrier settles. Different
peers share this database boundary; different connection objects have separate
queues. Multiple wrappers around the same object cannot create competing lanes.

Acquire the peer mutex first, then enter the database queue. Decisions check for
queue reentry before waiting for the peer mutex. Nested entry, self-drain and
callbacks escaped from a completed queue scope throw instead of deadlocking or
starting fresh work. Queue callbacks must await their own work, use only their
own raw SQL, and perform no network I/O, peer-lock acquisition or user interaction.
An operation error releases its slot. The queue itself makes no success claim
about persistence and does not reset the host's failure latch.

The browser's existing Web Lock owns the namespace across contexts. This Dart
queue is isolate-local; it does not coordinate separate connections or tabs.
CommonDatabase remains public for bootstrap and tests. Its direct callers bypass
the queue: never use direct runtime SQL as a new protocol writer. At this change,
production signalDb is passed only to WebSignalProtocolStore in RealWebClient;
its DAO owns key access, and its decision store owns decision SQL. Schema creation
runs synchronously during bootstrap before admitting protocol operations. The
comm_pipe database and chat worker have their own owners and are not joined to a
Signal transaction by this queue.

## Shutdown

WebStorage.close/destroy close Signal queue admission synchronously and wait for
already admitted operations, including their flushes, before disposing either
connection. Admission never reopens on that database object. A new account or
reopened namespace gets a new connection and queue. Concurrent close/destroy calls
are ordered: a second caller cannot release ownership while the first is still
closing files or deleting the namespace. A failed destroy retains ownership for
retry; a close releases it. Once released, this instance cannot retry a flush or
delete against the next owner's namespace. A flush after disposal, including a
bare flush that finishes after disposal, cannot report success.

There is no timeout that disposes the database underneath active storage work.
Hosts must still stop admission and drain full cipher/handler operations before
calling close/destroy: a cipher currently consists of several separate queue
entries. WebStorage cannot reconstruct the lifetime of a raw SessionCipher.
RealWebClient's existing pipeline drain remains required and tested.

## Failure and remaining work

Identity decisions retain their SQL transaction, persistence barrier and terminal
failure policy. WebStorage and its IndexedDB VFS retain their existing fail-stop
behavior. Ordinary key writes propagate barrier failures. Receive-side session
writes and prekey consumption retain flushMayFail: this allows already decrypted
plaintext to reach the chat handler before the failing session stops. No network
output is allowed after the host's storage failure latch.

This is a known recovery limitation, not a durable receive guarantee. The ratchet
can reach disk before the chat row; a replay may then be an uncommitted duplicate
and appear as an undecryptable placeholder. Enabling strict cipher-wide flush
failure now would discard available plaintext without solving recovery.
AM-3228 must design and implement a bounded, account/trust-bound durable replay
protocol with explicit retention, view-once, disappearing-message and encrypted
vault policies. AM-3226 can then activate whole-operation transactions and prove
SQL/IndexedDB failure and replay together. No new plaintext cache, foreground trust
policy, cryptographic primitive, or claim of Signal parity is introduced here.

## Verification

VM tests hold barriers while other DAO wrappers, batches and decision stores try
to proceed; cover independent connections, errors, reentry, escaped scopes and
shutdown admission. Chrome tests hold actual WASM-backed Signal writes, prove the
namespace remains held through close/destroy, and reopen IndexedDB to check kept
or deleted keys. Existing real Signal round trips, identity decisions and complete
receive-failure/drain tests remain part of validation.
