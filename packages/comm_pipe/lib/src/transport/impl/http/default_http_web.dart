import '../fetch_inbound_transport.dart' show HttpFetchGetResponse;
import '../outbound_transport.dart' show HttpBatchPostResponse;

/// The browser arm of [HttpBatchOutboundTransportConfig.post]'s fallback:
/// there is none. comm_pipe carries no browser HTTP client (it would add a
/// dependency the standalone package CI resolves on its own), so a browser
/// composition root injects `post` — as the native app already always does.
Future<HttpBatchPostResponse> defaultBatchPost({
  required Uri uri,
  required Map<String, String> headers,
  required String body,
  required Duration timeout,
}) => throw UnsupportedError(
  'comm_pipe has no built-in HTTP client in a browser: inject HttpBatchOutboundTransportConfig.post (PRD-279E E.1)',
);

/// The browser arm of [HttpFetchInboundTransportConfig.get]'s fallback: there
/// is none — inject `get`.
Future<HttpFetchGetResponse> defaultFetchGet({required Uri uri, required Map<String, String> headers, required Duration timeout}) =>
    throw UnsupportedError('comm_pipe has no built-in HTTP client in a browser: inject HttpFetchInboundTransportConfig.get (PRD-279E E.1)');
