/// Typed classification of an inbound decrypt failure. (PRD-235 IT-0.)
///
/// Lets the heal service and the inbound durability layer branch on a *kind*
/// instead of string-matching a free-text `reason`, so a benign replay is never
/// treated like a broken session and a wrong-address lookup is retried rather
/// than quarantined.
///
/// See [classifyDecryptFailure] for the exception → kind mapping.
enum DecryptFailureKind {
  /// Benign replay — the message key was already consumed. Never destructive;
  /// must NOT trigger a session reset/heal (Global Plan §31/§33/§35).
  duplicate,

  /// The referenced one-time prekey is gone (already consumed). Not locally
  /// recoverable — the session must be repaired / the message re-requested.
  missingPreKey,

  /// No usable session, or a MAC/authentication mismatch — the local session
  /// state cannot decrypt this ciphertext.
  noSession,

  /// A session EXISTED but its ratchet is desynced: the `SignalMessage` path
  /// raised a MAC failure on the present session AND the `PreKeySignalMessage`
  /// fallback also failed, so the ciphertext is genuine content bound to a dead
  /// ratchet — it will NOT decode on retry (PRD-235D IT-0). Unlike [malformed]
  /// (a wrong-address lookup with the session intact, which is retryable), this
  /// must be quarantined and re-requested (Layer B), not retried to death.
  ratchetDesync,

  /// AM-1730 — the peer is BRAND NEW (no stored session) and their PQXDH
  /// `PreKeySignalMessage` parsed and processed, but the inner whisper message
  /// then failed its MAC. That means the pre-key material the sender encrypted
  /// to does not match what this device holds privately: a de-synced one-time
  /// pre-key pool, which is the AM-1214 shape (fixed at source by AM-1261, but
  /// reachable again through a new race, server-side corruption or a restore
  /// edge).
  ///
  /// **Distinct from [ratchetDesync] on purpose.** That one documents "a session
  /// EXISTED but its ratchet is desynced"; here there is no session at all, and
  /// nothing about a ratchet is wrong. Folding this into `ratchetDesync` would
  /// make that doc comment false and would hide the condition inside the
  /// `inbound_decrypt_fail{kind}` counter that PRD-235B Phase D gates on.
  ///
  /// **Distinct from [noSession] on purpose too**, and this is the load-bearing
  /// half: `noSession` is a bare lookup miss — no session and nothing to prove
  /// the ciphertext was ever addressed to us — so healing it would tear down a
  /// healthy session and burn a peer one-time pre-key for a wrong-address
  /// artifact (S1 / AM-1322). A MAC failure *after* a successful PQXDH is
  /// evidence the message really was for this device, which is what makes a
  /// heal safe here and unsafe there.
  ///
  /// Recovery is a session rebuild against a fresh bundle; the ciphertext will
  /// never decode on retry, so it quarantines for Layer-B re-request exactly
  /// like [ratchetDesync].
  ///
  /// AM-5076 — also a classical first message
  /// (`MissingKyberPreKeyException`), which can never be decrypted here. The
  /// rebuild starts a PQXDH session from the peer's bundle; it is refused in
  /// turn while the peer publishes no Kyber prekey.
  bundleDesync,

  /// AM-968 — the peer is NOT new: it sent an ordinary whisper `SignalMessage`
  /// (it parsed as one, and is not a `PreKeySignalMessage`), so it holds a live
  /// session with this device, but this device has no session record for the
  /// sender's address at all. Our half of an established session was lost — a
  /// reinstall or restore that kept the identity, a restore reset whose
  /// `restore_ack` never reached the peer, a deleted contact.
  ///
  /// **Distinct from [bundleDesync] on purpose.** That one is a FIRST contact
  /// whose PQXDH failed; here the session existed and only our side of it is
  /// gone. They share a repair, but the `inbound_decrypt_fail{kind}` counter must
  /// tell a broken pre-key pool from lost session state.
  ///
  /// **Distinct from [noSession] and [malformed].** The peer will keep
  /// encrypting to the session it holds until it adopts a new one, so the
  /// ciphertext never decodes on retry and no later message recovers on its
  /// own. Recovery is a session rebuild whose heal-ping (a
  /// `PreKeySignalMessage`) the peer adopts, carrying the Layer-B nacks so the
  /// peer re-encrypts the lost content under that NEW session. A bare address
  /// under multi-device is still a wrong-address lookup, and the heal service
  /// still refuses it.
  lostSession,

  /// The ciphertext failed to parse. The dominant cause (PRD-235 §1.2 root
  /// cause 1) is a wrong-address lookup — a whisper `SignalMessage` parsed as a
  /// `PreKeySignalMessage`, surfacing as a protobuf "invalid tag (zero)". This
  /// is retryable under the correct device address; the session is intact.
  /// A whisper that found NO session record at all is [lostSession] instead
  /// (AM-968): retrying it reads the same empty store and never succeeds.
  malformed,

  /// The sender's identity key changed and could not be reconciled.
  untrustedIdentity,

  /// Anything not covered above.
  other,
}
