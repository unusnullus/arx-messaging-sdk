# Legacy Signal key migration — AM-3220

This native-only migration hardens the existing move from the account app
DB's `_LegacyCypherKey` table into its `signal_keys.db`. It does not alter Signal
wire formats, add user approval UI, or establish Signal security parity.

## Ownership and commit protocol

Foreground and Dart notification bootstrap await `SignalKeysMigrator` before
starting their protocol store. The host must already bind both files and the
expected registration ID to the same account. A nonempty source requires exactly
one matching `UserProfile`. Empty/absent legacy tables need no account identity.

1. Acquire the app DB write transaction; recheck the source and read a stable
   snapshot. All cooperating migrators use app DB then Signal DB lock order.
2. Hash the source rows in `(id, type)` order as UTF-8 JSON arrays containing
   `[integer id, string type, base64 key]`, using SHA-256. Never log that snapshot
   or its digest. The digest identifies a retry, not an authenticity proof.
3. Acquire the destination writer, require WAL mode, and temporarily set its
   synchronous mode to FULL **before** opening the destination write transaction.
4. Look up `SignalKeyMigration.name = legacy-crc32-v1`. An exact owner/digest
   match makes the operation cleanup-only, without translating or writing keys.
   A differing receipt refuses the operation. With no receipt, any existing
   `CypherKey` row refuses the operation, including a partial old migration.
5. For an empty destination, validate all translations, insert all keys using
   plain INSERT, and insert the receipt in the **same transaction**. Commit it
   durably, then restore the previous writer synchronous mode.
6. Drop the legacy table and commit the source transaction. Failures propagate;
   bootstrap must not continue on a failed migration.

SQLite transactions, rather than an isolate-local mutex, serialize writers to
these files. The two databases do not share an atomic transaction: the durable
receipt bridges the commit/cleanup boundary. FULL in WAL mode syncs commits;
NORMAL alone can lose recent commits on power loss. See SQLite's
[synchronous documentation](https://sqlite.org/pragma.html#pragma_synchronous).
The guarantee assumes a functioning filesystem/VFS honoring SQLite syncs.

## Recovery states

| State | Behavior |
| --- | --- |
| Source absent | No-op; no source write transaction. |
| Source empty | Drop empty table; leave destination unchanged. |
| No receipt, empty destination, valid source | Import atomically and clean up. |
| Copy, validation, or receipt-write failure | Roll back destination; retain source. |
| Destination committed, source cleanup interrupted | On retry, matching receipt only removes source. |
| Newer keys/decisions or consumed keys after committed import | Retry preserves them; never replays source keys. |
| Destination populated without receipt | Refuse and preserve both stores for recovery. |
| Changed source or owner after receipt | Refuse and preserve both stores for recovery. |

`CypherKeyDao.deleteAll()` intentionally leaves the receipt intact. Deleting an
account's database file removes both keys and receipt. Do not copy a receipt to
another account, remove it to force import, or restore only one of the paired
databases. This protocol cannot detect malicious local modification, deletion
of its receipt, or coordinated rollback of both databases. It does not repair
past imports that already discarded legacy rows.

## Legacy mapping and refusal policy

Supported rows remain byte-for-byte copies: local IDENTITY maps to `__local__`,
peer IDENTITY and SESSION map to their registration IDs, and PRE_KEY and
SIGNED_PRE_KEY use nonnegative numeric IDs as strings. This migration does not
parse cryptographic records or certify their validity.

An unknown type, sender key, identity decision, malformed row, missing contact,
reserved/empty address, or distinct addresses sharing a CRC32 refuses the whole
snapshot. No row is silently skipped. An orphan session is not guessed to be a
new peer; current pins and decisions are not replaced to make startup succeed.

Errors expose only `invalidSource`, `destinationInUse`, `sourceChanged`, or
`storage`. Raw SQL exceptions, key bytes, registration IDs, and digests are not
forwarded by the migrator. Successful logging contains only the row count.

Ambiguous or previously partially migrated accounts will stop messenger startup
instead of silently losing data. There is no automatic reconciliation UI in
this change. For support: keep both account stores intact, record the redacted
category and app version, stop all writers before investigating locally, and
ship a reviewed recovery fix. Never request key/database contents in telemetry
or support tickets, and never use a key reset as an automatic migration retry.

## Compatibility and rollback

Native Signal DB `user_version` moves atomically from the previous unversioned
schema (0) to 1, preserving `CypherKey` and adding only `SignalKeyMigration`.
Unknown future versions are refused. App DB schema, backup format, native
preview CypherKey reads, and browser/OPFS schemas remain unchanged.

Older code ignores the extra table, but its legacy migrator is unsafe whenever
source rows remain. Do not roll such accounts back to the old migrator. Pause
the rollout and ship a forward fix retaining the receipt protocol; ordinary
application rollback is safe only after confirming source cleanup for each
affected account. Do not drop the receipt table or downgrade `user_version`.

## Verification and limits

Integration tests use real file-backed SQLite connections with injected insert,
receipt, and source-cleanup failures. They reopen both stores across the
commit/cleanup boundary, delete sessions/prekeys or all keys, change pins and
decisions, alter source/account, race independent handles, and use a real CRC32
collision. They check FULL on the actual writer and restoration afterward.
Package tests cover v0 upgrade, repeated reopen, and future-schema refusal.
These are fault-injection tests, not physical power-loss or multi-process device
tests. Both production Android flavors and device interruption tests remain
release qualification work. Live cross-context crypto coordination is tracked
separately by AM-3192.
