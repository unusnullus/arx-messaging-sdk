# Architecture, API and error contract

The application owns account selection, authentication, event types and their
encryption classification, prekey HTTP callbacks, platform lifecycle and durable
application content. `SecureMessengerFactory.create` composes the real pipe and
crypto behind the existing ports. Use `signal_secure_messenger.dart` for its facade;
store/transport implementations remain available through their existing barrels.
No API is renamed by this extraction.

Outbound: host event → codec/session → durable outbox → batch transport.
Inbound: transport → durable pipe receipt → decode → host handler → host content
commit → explicit `confirmInboundCommitted`, when the existing commit gate is on.
Transport acceptance, HTTP acceptance, peer ACK and host content commit are distinct
events; none should be reported as the others.

Keep event IDs and recipient addressing unchanged through retries and redelivery.
Persist content and its event-ID marker atomically before confirming the commit.
Pass `wasContentCommitted` only if the host actually provides that atomic marker.
ARX's baseline does not wire this callback; this repository move
does not repair its known group duplicate-to-hole transaction boundary.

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

Groups continue using the existing Sender Keys implementation. Files use the
existing cipher; calls use messaging for classified signaling while media/system
UI remain outside these five packages. Native iOS extensions and browser storage
adapters require the separate host integration described in publication.md.

Test support remains available from `signal_crypto/testing.dart`,
`arx_signal_rust/testing.dart`, and `signal_secure_messenger/testing.dart`.
Host tests that import package test directories still need the AM-4191 migration;
do not delete those imports or internal packages before that work is accepted.

## External package resolution

Use one repository URL and full commit SHA for all five runtime packages. Keep
the package paths under `packages/` and preserve the host's dependency overrides.
Relative dependencies inside those packages resolve within the same Git revision;
the standalone consumer check exercises this actual Pub behavior.

The SDK workspace lock does not constrain a consuming app. The host must retain
its own lock and compare versions/hashes before accepting a pin change. The SDK's
root overrides document the baseline constraints, not a request to upgrade them.
AM-4191 prepares the host's tooling/test paths; AM-4192 changes its dependency pin.
No host dependency has been switched by this candidate.
