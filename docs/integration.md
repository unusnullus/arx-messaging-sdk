# Architecture, API and error contract

The application owns account selection, authentication, event types and their
encryption classification, prekey HTTP callbacks, platform lifecycle and durable
application content. Import `signal_secure_messenger.dart` and use
`SecureMessengerFactory.create` to connect the transport and encryption services.

## Delivery and persistence

- Outbound events go through the codec and session layer, the durable outbox
  and then the batch transport.
- Inbound events go through durable receipt, decoding and the host handler.
  When the commit gate is enabled, call `confirmInboundCommitted` after
  committing the content in the application.

Transport acceptance, HTTP acceptance, peer acknowledgement and host content
commit are distinct events.

Keep event IDs and recipient addressing unchanged through retries and redelivery.
Persist content and its event-ID marker atomically before confirming the commit.
Pass `wasContentCommitted` only if the host actually provides that atomic marker.
A host without an atomic commit marker cannot use that callback to establish
that an earlier delivery was saved.

Preserve dynamic PQ, ACK-after-decode and commit-ledger callbacks. Publishing
Kyber prekeys does not by itself recreate all existing sessions. Do not reset
keys or sessions when moving package sources. Keep account-specific DB filenames,
legacy fallback, Signal DB version 1 and EventStore schema 14 unchanged.

Inject the existing transport, file-cipher, storage, clock and signing adapters.
Keep a single intended session owner per account and await `shutdown()` before
closing supplied stores. Wallet callbacks and installation identity remain host
responsibilities; this SDK does not acquire or reset a wallet.

Errors retain their original contracts: prekey/auth callback failures, codec
failures, quarantine events and transport dispositions must be handled through
the existing interfaces. A failed or quarantined decode is not successful delivery.
Do not turn failures into empty payloads or acknowledge uncommitted content.
Do not log plaintext, credentials or key material in production diagnostics.

## Groups and platform integration

Send one pairwise-encrypted copy per recipient device. The SDK quarantines
legacy Sender Key frames as undecryptable messages and preserves the group ID when readable.
See the [migration guide](migrating-from-dart-signal.md) for removed APIs,
session records and key initialization.

The SDK carries call signaling. The application handles media, system UI,
native iOS extensions and browser storage adapters. See the
[source overview](publication.md) for the boundary between the two.

Test support remains available from `signal_crypto/testing.dart`,
`arx_signal_rust/testing.dart`, and `signal_secure_messenger/testing.dart`.
Use the exported test-support package for the shared EventStore contract.

## External package resolution

Use one repository URL and full commit SHA for all five runtime packages. Keep
the package paths under `packages/` and preserve the host's dependency overrides.
Relative dependencies inside those packages resolve within the same Git revision;
the standalone consumer check exercises this actual Pub behavior.

The SDK workspace lock does not constrain a consuming app. The host must retain
its own lock and compare versions/hashes before accepting a pin change. The SDK's
root overrides document the baseline constraints, not a request to upgrade them.
