# Encrypted Signal key store

`signal_keys.db` can be a SQLCipher database (AM-5081). Other databases stay
plaintext. The host supplies the SQLCipher library and the key; this package
links neither. Without a cipher nothing changes.

## Names

Hosts keep passing the base name, `<stem>.db`. The file name alone decides what
a store is (`SignalKeyStorePaths`):

| Entry | Meaning |
|---|---|
| `<stem>.enc.db` | The encrypted store. If it exists, the base file is never used. |
| `<stem>.db` | The plaintext store, or the tombstone of a converted one. |
| `<stem>.db-shm` | A **directory** once the base file is a tombstone. |
| `<stem>.enc-tmp` | The conversion's working file. |
| `<stem>.enc-lock` | Empty database whose lock serialises conversions. |

Every opener, native ones included, applies the same rule:

1. `<stem>.enc.db` exists: open it keyed. No key, a wrong key or no SQLCipher is
   an error.
2. Else the base file exists: open it without a key and without `CREATE`. On
   `SQLITE_NOTADB` check rule 1 once more, then fail.
3. Neither exists: only an explicit "create store" path may create one.

Whatever handles the store by name (removal, wipe, moves, backup exclusion, file
protection, disk statistics) must cover `SignalKeyStorePaths.allPaths`, delete
`<stem>.db-shm` as a directory, move the encrypted file before the tombstone,
and not read `<id>.enc` as an account id.

## Key and settings

A raw 256-bit key and a 16-byte salt (`SignalKeyCipher`), kept together by the
host. Check that `PRAGMA cipher_version` returns a value, and fail without
sending the key if it does not. Then, before any other statement:

```sql
PRAGMA key = "x'<64 hex digits of key><32 hex digits of salt>'";
PRAGMA cipher_compatibility = 4;
PRAGMA cipher_page_size = 4096;
PRAGMA cipher_hmac_algorithm = HMAC_SHA512;
PRAGMA cipher_kdf_algorithm = PBKDF2_HMAC_SHA512;
PRAGMA cipher_plaintext_header_size = 32;
```

The first 32 bytes stay plaintext so that iOS treats the file as a SQLite
database and does not kill a suspended process holding its WAL lock. Without a
key, SQLite then usually reports `SQLITE_ERROR` "unsupported file format" for
the encrypted file, not only `SQLITE_NOTADB` or `SQLITE_CORRUPT`; a reader
that falls back to the key on failure has to accept all three.

`SignalKeyCipher.setUpIsolate` points `package:sqlite3` at SQLCipher on each
isolate that opens a connection. Keep one SQLite library in the process: POSIX
locks do not protect two copies from each other.

## Conversion

`SignalStoreMigrator.migrate(basePath, cipher, acquireLease: …)`:

1. Takes the host's lease and the conversion lock, removes a stale fence and
   the working file.
2. Holds writers off with `BEGIN IMMEDIATE`, exports to the working file with
   `sqlcipher_export`, compares schema and rows, and verifies the result with
   both integrity checks.
3. Checks the time budget, then commits `BEFORE INSERT/UPDATE/DELETE` triggers
   that reject every row write (`signal_store_migrating`) and checkpoints.
4. **Commit point:** exclusive rename to `<stem>.enc.db`.
5. Opens the encrypted file, then replaces the base file with a tombstone that
   is not a database, and leaves a directory at `<stem>.db-shm`.

Call `SignalStoreMigrator.clearStaleFence` at every foreground start before the
store is opened, also when no conversion will run: after a kill between steps 3
and 4 the plaintext store rejects writes until then. Call `migrate` at every
foreground start once an encrypted file exists, until
`SignalKeyStorePaths.isBaseRetired`.

A handle left on the old file gets an error on every row write, so the lease
only avoids those errors. Two things the fence does not cover:

- A connection that had read the old file may still have a schema statement
  (`CREATE TABLE`, `PRAGMA user_version`) accepted. It goes to the unlinked WAL
  and is never read. No opener issues one on a version 1 store, and `migrate`
  converts no other version.
- Sending a ciphertext whose ratchet write was rejected is the caller's error
  to avoid.

The old plaintext blocks are unlinked, not erased; flash storage may keep them.
An app version without this support fails to open a converted store and creates
nothing. Converting back is not implemented.

## Platforms

Tests run on macOS. `renameExclusively` uses `renamex_np(RENAME_EXCL)` on iOS
and macOS and `renameat2(RENAME_NOREPLACE)` where libc exports it (glibc 2.28,
Android API 30). On older Android and on Windows it checks and then renames,
which only the conversion lock protects; Windows would need `MoveFileExW`
without `MOVEFILE_REPLACE_EXISTING`. Windows also has no directory `fsync`, and
refuses to replace a file another process has open. Linux, Android, iOS and
Windows behaviour has not been run.

## Tests and CI

Tests that need SQLCipher load `ARX_TEST_SQLCIPHER_LIB` (or an installed system
package) and are reported as skipped otherwise. CI has none yet: it needs a
pinned, checksum-verified SQLCipher 4 library per desktop runner and that
variable set. The tests were run with the macOS library of Zetetic's
`SQLCipher.xcframework` 4.21.0
(sha256 `3797c858cee28ee9fca7f58a93cadee1fc461508c5ebd444e083f2cf16a8c03c` of
the published archive).
