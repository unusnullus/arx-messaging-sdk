import 'dart:convert';
import 'dart:io';

import '../fetch_inbound_transport.dart' show HttpFetchGetResponse;
import '../outbound_transport.dart' show HttpBatchPostResponse;

/// The native fallback for [HttpBatchOutboundTransportConfig.post].
Future<HttpBatchPostResponse> defaultBatchPost({
  required Uri uri,
  required Map<String, String> headers,
  required String body,
  required Duration timeout,
}) async {
  final HttpClient client = HttpClient();
  try {
    final HttpClientRequest request = await client.postUrl(uri).timeout(timeout);
    headers.forEach(request.headers.set);
    final List<int> bodyBytes = utf8.encode(body);
    request.headers.contentLength = bodyBytes.length;
    request.add(bodyBytes);

    final HttpClientResponse response = await request.close().timeout(timeout);
    final String responseBody = await utf8.decodeStream(response).timeout(timeout);

    return HttpBatchPostResponse(statusCode: response.statusCode, body: responseBody);
  } finally {
    client.close(force: true);
  }
}

/// The native fallback for [HttpFetchInboundTransportConfig.get].
Future<HttpFetchGetResponse> defaultFetchGet({required Uri uri, required Map<String, String> headers, required Duration timeout}) async {
  final HttpClient client = HttpClient();
  try {
    final HttpClientRequest request = await client.getUrl(uri).timeout(timeout);
    headers.forEach(request.headers.set);
    final HttpClientResponse response = await request.close().timeout(timeout);
    final String responseBody = await utf8.decodeStream(response).timeout(timeout);
    return HttpFetchGetResponse(statusCode: response.statusCode, body: responseBody);
  } finally {
    client.close(force: true);
  }
}
