/// Result of settling the pipe's queue and dedup ledger, not the host's chat
/// transaction. An event ID is not an authenticated receive receipt (AM-3230).
enum InboundQueueSettlementResult {
  /// An eligible row was retired together with its dedup entry.
  settled,

  /// The row was already absent and its dedup entry still exists.
  alreadySettled,

  /// The row is absent without a ledger entry, or is pending/quarantined.
  /// No ledger entry or queue mutation was made by this operation.
  notReady,
}

/// Optional SQL capability. This alone makes NO durability claim: browser
/// SQLite needs a separate persistence barrier after the synchronous commit.
abstract interface class AtomicInboundQueueSettlementStore {
  Future<InboundQueueSettlementResult> settleInboundQueueAtomically(String eventId);
}

/// Optional storage capability whose successful result includes the backend's
/// persistence barrier. Errors must propagate. Discard a failed instance and
/// inspect durable state on reopen; a failed barrier may follow a durable commit.
abstract interface class DurableInboundQueueSettlementStore {
  Future<InboundQueueSettlementResult> settleInboundQueueDurably(String eventId);
}

/// Optional facade capability; legacy commit confirmation stays best-effort.
///
/// This checks only queue settlement. The caller must first establish durable
/// application terminal state. It does not authenticate `eventId`, validate an
/// application receipt, send an ACK, or permit recovery-content cleanup by itself.
/// AM-3230 adds that higher-level contract; AM-3233 owns activation.
abstract interface class CheckedInboundQueueSettlement {
  Future<InboundQueueSettlementResult> confirmInboundCommittedChecked(String eventId);
}

/// Fixed diagnostic: SQLite errors can include SQL and user-controlled values.
final class InboundQueueSettlementFailed implements Exception {
  const InboundQueueSettlementFailed();

  @override
  String toString() => 'Inbound queue settlement failed; reopen storage before retrying.';
}
