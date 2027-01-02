import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart' show EventType, FetchDrainObserver, OutboundPipe, QuarantinedInboundEvent;
import 'package:signal_crypto/signal_crypto.dart' show SignalKeyCipher;

import '../logging/secure_messenger_log_config.dart';

/// Configuration for [SecureMessenger] construction.
///
/// Per-component logging is configured through [logConfig].
/// Default is fully silent (all component slots `null`).
class SecureMessengerConfig {
  final int batchIntervalMs;

  /// Maximum events per outbound batch.
  ///
  /// Forwarded into `CommPipeConfig.batchMaxSize` and ultimately into
  /// `BatchConfig.maxBatchSize`. PRD-CP-42 hard-caps this at
  /// `kBatchApiMaxEvents` (150) inside `comm_pipe`; values above 150
  /// throw `ArgumentError` from `BatchConfig.checked` at construction.
  final int batchMaxSize;
  final Duration connectionTimeout;

  /// Per-component logging configuration.
  ///
  /// Use [SecureMessengerLogConfig.uniform] for a single callback everywhere,
  /// [SecureMessengerLogConfig.allCrypto] for crypto-only, or set individual
  /// component slots for fine-grained control.
  final SecureMessengerLogConfig logConfig;

  /// PRD-CP-43 — enable the comm_pipe self-heartbeat liveness probe.
  /// Forwarded verbatim into `CommPipeConfig`. Defaults to `false`.
  final bool heartbeatEnabled;

  /// PRD-CP-43 — heartbeat idle interval `T` (default 10 s).
  final Duration heartbeatInterval;

  /// PRD-CP-43 — reconnect threshold as a multiple of [heartbeatInterval]
  /// (default 1.5).
  final double heartbeatReconnectMultiplier;

  /// PRD-CP-43 — resolves this device's own address (registration id).
  /// Required when [heartbeatEnabled] is `true`; `null` disables the probe.
  final String Function()? heartbeatSelfAddrProvider;

  /// PRD-253 — connectivity predicate gating the heartbeat's grace-expiry
  /// force-reconnect, so an offline device does not wake the radio every window.
  final bool Function()? heartbeatIsNetworkAvailable;

  /// PRD-235 IT-2b — when this returns true, the inbound pipe ACKs a `needsAck`
  /// event only after its ciphertext decrypts (undecryptable events are left
  /// un-ACKed for the server to redeliver). Re-evaluated per event; `null` →
  /// the pipe default (ACK-before-decode). Cross-version-visible → flag-gated.
  final bool Function()? ackAfterDecode;

  /// AM-3011 — how long a SUBMITTED outbound row is kept before the TTL sweep
  /// deletes it. `Duration.zero` or any negative value DISABLES the sweep.
  ///
  /// Read ONCE, when the session's pipe is built — unlike [ackAfterDecode],
  /// which is a predicate re-evaluated per event. Forwarded verbatim into
  /// `CommPipeConfig.submittedRetention`.
  ///
  /// THERE IS NO REMOTE FLAG BEHIND THIS. An earlier revision of this comment
  /// promised "a rollback without a store release"; that was never true, and
  /// saying it hid an unwired composition site through three reviews. Turning
  /// the sweep off today means editing the value at a composition site and
  /// shipping. Making it genuinely remote needs a feature gate, a field on the
  /// remote-control config and a backend flag — none of which exist, and none
  /// of which AM-3011 asked for. Say so plainly rather than implying otherwise.
  final Duration submittedRetention;

  /// PRD-235 IT-8 — notified when an inbound event is quarantined for an
  /// undecryptable ciphertext, so the host can insert a "couldn't decrypt"
  /// placeholder. Forwarded verbatim into `CommPipeConfig.onQuarantined`.
  final void Function(QuarantinedInboundEvent)? onQuarantined;

  /// AM-5301 — awaited before an inbound event is retired as a hole, and before
  /// [onQuarantined]: a host that persists its placeholder here never loses an
  /// event without a trace. If it throws, the event stays and is reported again;
  /// one the host itself could not save, and that is not kept, only with
  /// [wasContentCommitted], else [onQuarantined] is told at once.
  /// Forwarded verbatim into `CommPipeConfig.beforeQuarantine`.
  final Future<void> Function(QuarantinedInboundEvent)? beforeQuarantine;

  /// AM-3269 — notified once per catch-up drain, with the drain's outcome
  /// and the pipe's trigger label, so a host can count the drains that did
  /// NOT complete (a 5xx, a timeout or a thrown request used to look exactly
  /// like an empty server queue). Forwarded verbatim into
  /// `CommPipeConfig.onFetchDrain`.
  final FetchDrainObserver? onFetchDrain;

  /// PRD-235B Phase C — commit-ledger gate. When it returns true for an event
  /// type, that dispatched event's inbound row is kept until the host confirms a
  /// durable commit via [SecureMessenger.confirmInboundCommitted], closing the
  /// dispatch→commit crash-loss window. Forwarded verbatim into
  /// `CommPipeConfig.awaitInboundCommit`; `null` keeps every event on the legacy
  /// grace path (the feature ships dark until the host supplies a predicate).
  final bool Function(EventType)? awaitInboundCommit;

  /// AM-2066 — forwarded to `CommPipeConfig.isDurableContent`: set membership
  /// only, independent of any feature flag. Lets the pipe tell "not durable
  /// content" apart from "durable content, ledger currently off".
  final bool Function(EventType)? isDurableContent;

  /// PRD-261 IT-1 — host-provided ATOMIC committed discriminator (keyed by wire
  /// eventId, written atomically with the durable content commit). Forwarded
  /// verbatim into `CommPipeConfig.wasContentCommitted`; the pipe consults it
  /// before promoting a group `duplicate` to a hole (which deletes the sender's
  /// key). `null` (default) → the promotion never fires (no risk of deleting a
  /// healthy chain in a crash window); the host wires it only once it can write
  /// the marker atomically with the content insert.
  final Future<bool> Function(String eventId)? wasContentCommitted;

  /// AM-4509 (PRD-329) — whether the host already took an inbound event: decrypted, stored and acknowledged it (the push
  /// handler in the iOS notification extension or the Android push isolate). Forwarded verbatim into
  /// `CommPipeConfig.wasHandledElsewhere`: a `true` retires the event without decoding it, because decoding it again would be a
  /// second decrypt of a ratchet step that already advanced. Asked when a pass takes events up, not while they are stored
  /// (AM-5356). `null` (the default) never asks.
  final Future<bool> Function(String eventId)? wasHandledElsewhere;

  /// AM-5356 — forwarded verbatim into `CommPipeConfig.whichHandledElsewhere`: the same question for a whole batch, asked instead of
  /// [wasHandledElsewhere].
  final Future<Set<String>> Function(List<String> eventIds)? whichHandledElsewhere;

  /// AM-5356 — forwarded verbatim into `CommPipeConfig.beforeDecode`: awaited before each event of a batch is taken up, so that
  /// [mayKeepDecoded] can answer at once; `true` for one the host took itself meanwhile.
  final Future<bool> Function(String eventId)? beforeDecode;

  /// AM-5301 — forwarded verbatim into `CommPipeConfig.mayKeepDecoded`: whether the decoded payload of an inbound event may be kept in the event store until the host confirms its
  /// commit. The pipe asks for durable content only ([awaitInboundCommit]), after the decode and before the one-time key it
  /// used is settled, so the content survives an end of the process at any moment. It is kept as plaintext in the event
  /// store's file: answer `false` for whatever must never be written down. Everything that encrypts or decrypts waits for the
  /// answer, so give it at once, and never by way of the messenger.
  /// `null` (the default) or an error keeps nothing.
  final FutureOr<bool> Function(EventType type, Map<String, dynamic> payload, String? sender)? mayKeepDecoded;

  /// Selects durable parked redeliveries whose tries count when the host begins work.
  /// When opting in, select all durable types the host can keep.
  /// A parked retry can wait indefinitely until work begins.
  /// Await `beginParkedInboundWork()` as the handler's first statement.
  /// If the future fails, stop that conversation's queue or call begin again before proceeding.
  final bool Function(EventType)? signalParkedInboundWork;

  /// AM-4509 (PRD-329 D7) — forwarded verbatim into `CommPipeConfig.acquireDecodeLease`: the host's lease around a decode
  /// pass, so the push handler and the app never advance the Signal ratchet at once. Returns the release callback, or `null`
  /// when the other process holds the lease (the pass is skipped and retried). `null` (the default) means no lease is needed.
  final Future<void Function()?> Function()? acquireDecodeLease;

  /// AM-497 (PRD-332 D9) — forwarded verbatim into `CommPipeConfig.acquireEncodeLease`: the host's lease around the encode of
  /// one encrypted event for one recipient, so a push handler that encrypts (a reply from a notification) and the app never
  /// advance one Signal session at once. A `null` result fails that recipient. `null` (the default) means no lease is needed.
  /// See `CommPipeConfig.acquireEncodeLease` for sharing one lock with [acquireDecodeLease].
  final Future<void Function()?> Function()? acquireEncodeLease;

  /// AM-1261 — one-time repair of a server one-time-pre-key pool corrupted by
  /// the pre-fix replenish race. On the first start where [shouldResyncPreKeys]
  /// returns true, the device forces one full replenish so the server (which
  /// REPLACEs its pool with exactly what is sent) overwrites the bad material
  /// with a fresh full batch; [onPreKeyResyncComplete] then persists the
  /// done-flag so it runs exactly once. Both null → resync disabled (default).
  final Future<bool> Function()? shouldResyncPreKeys;
  final Future<void> Function()? onPreKeyResyncComplete;

  /// AM-1809 — SQLCipher passphrase for the databases the DI opens itself
  /// (`eventStoreDbPath` → `comm_pipe_events.db`, `protocolStoreDbPath` →
  /// `signal_keys.db`). Ignored for a store the host passes in, as with
  /// `SecureMessengerFactory.create`: open those with
  /// `EventStoreSqlite.open(encryptionKey:)` and
  /// `SignalKeyDatabase.open(encryptionKey:)`. `null`
  /// (default, arx) keeps both databases unencrypted. When set, the host must
  /// link SQLCipher (`sqlcipher_flutter_libs`); the open fails otherwise, and
  /// also when the key does not open an existing file.
  final String? databaseEncryptionKey;

  /// AM-5081 — SQLCipher raw key and salt for `signal_keys.db` alone, opened
  /// from `protocolStoreDbPath` (the base name; see `SignalKeyStorePaths`). It
  /// does not key the event store, and takes precedence over
  /// [databaseEncryptionKey] for the protocol store.
  final SignalKeyCipher? protocolStoreEncryptionKey;

  /// AM-5081 — passed to `SignalKeyDatabase.open(createIfMissing:)`. Set false
  /// for every messenger that must not create a store (background isolates).
  /// `null` keeps that method's default.
  final bool? createProtocolStoreIfMissing;

  /// AM-1809 — allow uncompressed pairwise JSON payloads from legacy
  /// Android clients. Forwarded to `SignalCodec.acceptUncompressedPayloads`.
  /// Defaults to `false`.
  final bool acceptUncompressedPayloads;

  /// AM-5073 — whether a device whose identity key the verifier refused is left
  /// alone for ten minutes. Set false only if the host's `PreKeyProvider`
  /// remembers refusals itself: every key fetch spends one of the device's
  /// one-time prekeys.
  final bool rememberRefusedIdentities;

  /// Has no effect (AM-5076). Every new session needs a Kyber prekey, so the
  /// messenger always generates Kyber keys and always starts PQXDH sessions;
  /// the backend must accept the Kyber fields (`api-v3-kyber-prekeys.md`).
  /// It remains so that existing callers compile.
  final bool Function()? postQuantumEnabled;

  const SecureMessengerConfig({
    this.batchIntervalMs = 500,
    this.batchMaxSize = 100,
    this.connectionTimeout = const Duration(seconds: 10),
    this.logConfig = const SecureMessengerLogConfig(),
    this.heartbeatEnabled = false,
    this.heartbeatInterval = const Duration(seconds: 10),
    this.heartbeatReconnectMultiplier = 1.5,
    this.heartbeatSelfAddrProvider,
    this.heartbeatIsNetworkAvailable,
    this.ackAfterDecode,
    this.submittedRetention = OutboundPipe.kDefaultSubmittedRetention,
    this.onQuarantined,
    this.beforeQuarantine,
    this.onFetchDrain,
    this.awaitInboundCommit,
    this.isDurableContent,
    this.wasContentCommitted,
    this.wasHandledElsewhere,
    this.whichHandledElsewhere,
    this.beforeDecode,
    this.mayKeepDecoded,
    this.signalParkedInboundWork,
    this.acquireDecodeLease,
    this.acquireEncodeLease,
    this.shouldResyncPreKeys,
    this.onPreKeyResyncComplete,
    this.databaseEncryptionKey,
    this.protocolStoreEncryptionKey,
    this.createProtocolStoreIfMissing,
    this.acceptUncompressedPayloads = false,
    this.rememberRefusedIdentities = true,
    this.postQuantumEnabled,
  });
}
