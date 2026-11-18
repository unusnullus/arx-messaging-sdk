import 'fetch_drain_result.dart';
import 'inbound_transport.dart';

/// Trigger-driven inbound transport for recovering events that were
/// missed by the realtime transport.
///
/// **Message-agnostic by contract.** This interface MUST NOT reference
/// any specific event type, payload shape, or caller intent. Its sole
/// job is to drain whatever the underlying source has pending and
/// hand each entry off as an opaque [RawInboundEvent]. Type routing,
/// codec resolution, dispatch, and any per-type semantics (awaiters,
/// processors, UI side-effects) are exclusively the job of `InboundPipe`
/// and the subscribers downstream — exactly as for the realtime
/// [InboundTransport].
///
/// Unlike [InboundTransport], this transport does NOT push events
/// continuously. `InboundPipe` calls [drainPending] on demand
/// (typically on every realtime-transport `disconnected → connected`
/// transition). The transport hits its underlying source (typically
/// HTTP `GET /api/v3/events`), converts each entry into a
/// [RawInboundEvent], and emits them on [events].
///
/// `InboundPipe` is expected to subscribe to [events] alongside the
/// realtime [InboundTransport.events] stream, so both sources converge
/// on the same dedup + decode + dispatch pipeline. `DedupTracker`
/// guarantees that an event delivered by both paths is processed at
/// most once.
///
/// **Lifecycle.** Implementations are responsible for their own
/// in-flight de-duplication: a second concurrent [drainPending] call
/// while one is already in progress should coalesce (return the same
/// future) rather than issue a second underlying request.
///
/// **Failure mode.** Implementations MUST swallow transport errors
/// (network down, non-2xx, malformed payloads) and report the failure
/// in the result rather than throwing. The caller has no recovery
/// action other than retrying later; the existing realtime transport
/// and any awaiters in the host remain the safety net.
abstract class FetchInboundTransport {
  /// Stream of raw events produced by [drainPending] calls.
  ///
  /// Backed by a broadcast controller so `InboundPipe` can subscribe
  /// once at construction time and receive every drained event over
  /// the lifetime of the transport.
  Stream<RawInboundEvent> get events;

  /// Drain whatever pending events the underlying source has and emit
  /// them on [events].
  ///
  /// AM-3269 — returns a [FetchDrainResult] rather than a bare count. Five
  /// different conditions used to answer `0` (empty queue, non-2xx, timeout,
  /// thrown error, disposed transport) and a caller could not tell a catch-up
  /// that never happened from one that found nothing. The count is still
  /// available as [FetchDrainResult.emitted].
  ///
  /// [timeout] caps the wall-clock time the implementation may spend.
  /// On expiry the implementation MUST return a result with
  /// [FetchDrainOutcome.timedOut] without throwing.
  ///
  /// **Failure mode.** Implementations MUST still swallow transport errors
  /// (network down, non-2xx, malformed payloads) and REPORT them in the
  /// result rather than throwing.
  ///
  /// **Implementations MUST NOT** accept any per-event-type filter,
  /// per-event-id hint, payload-shape constraint, or other
  /// caller-intent parameter. The transport drains uniformly. If a
  /// caller needs to wait for a specific event, it pairs this call
  /// with a host-side awaiter that subscribes via the standard
  /// dispatch path.
  Future<FetchDrainResult> drainPending({Duration timeout = const Duration(seconds: 10)});

  /// Release any resources held by the transport (HTTP clients,
  /// stream controllers). Safe to call multiple times.
  Future<void> dispose();
}
