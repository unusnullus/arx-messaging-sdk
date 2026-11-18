import 'inbound_transport.dart';

/// Fetches a single inbound event by UUID from the underlying source.
///
/// Sibling to [FetchInboundTransport]: where that interface drains pending
/// events without caller-intent parameters, this one looks up exactly one
/// event the caller learned about out-of-band (typically via a push payload).
abstract class SingleEventFetcher {
  /// Fetches the inbound event with id [uuid].
  ///
  /// Returns `null` when the event is not available (404, network failure,
  /// timeout, or malformed payload). Never throws.
  Future<RawInboundEvent?> fetchSingle(String uuid, {Duration timeout = const Duration(seconds: 5)});

  /// Release any handles held by the fetcher. Safe to call multiple times.
  Future<void> dispose();
}
