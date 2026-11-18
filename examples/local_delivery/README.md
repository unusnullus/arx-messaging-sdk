# Local encrypted delivery

Run from this directory after resolving the root workspace:

```sh
dart run bin/main.dart
```

The example creates two fresh synthetic identities and disposable databases.
It uses `SecureMessengerFactory`, the Rust-backed codec, `SqliteProtocolStore`,
`EventStoreSqlite` and the production `HttpBatchOutboundTransport`. An ephemeral
loopback HTTP server delivers batches through a simulated realtime input port.
It never contacts the application backend or opens existing account storage.

The run fails unless:

- HTTP receives encrypted payloads, not the plaintext marker;
- the original event ID is preserved through decode and content persistence;
- a peer ACK follows durable content storage and the sender reaches `delivered`;
- immediate duplicate delivery produces one application event;
- reopening the receiver preserves its identity and deduplication state;
- the receiver can reply through its persisted session after reopening.

The example illustrates the host's content-commit responsibility. It is not a
Pusher, application lifecycle, upgrade, power-loss or multi-process test.
Those remain covered by component suites and the later host acceptance matrix.
