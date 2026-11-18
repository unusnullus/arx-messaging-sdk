import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import '../fixtures/test_event_types.dart';

/// A request header value can be a credential: the transports' debug lines
/// name the headers a request carried, never their values. The web client is
/// a caller whose `headersProvider` carries the live bearer.
void main() {
  const String secret = 'tok-SECRET-123'; // gitleaks:allow — inert test fixture
  const Map<String, String> credentials = <String, String>{
    'authorization': 'Bearer $secret',
    'cookie': 'session=$secret',
    'x-messenger-installation-token': secret,
    'mtls_secret': secret,
  };

  test('the events drain logs the header names, never a value', () async {
    final List<String> logs = <String>[];
    final HttpFetchInboundTransport fetch = HttpFetchInboundTransport(
      config: HttpFetchInboundTransportConfig(
        endpoint: Uri.parse('http://127.0.0.1:1/api/v3/events'),
        headersProvider: () => credentials,
        get: ({required Uri uri, required Map<String, String> headers, required Duration timeout}) async {
          expect(headers['authorization'], 'Bearer $secret', reason: 'the request itself still carries the value');
          return const HttpFetchGetResponse(statusCode: 200, body: '');
        },
        onLog: (LogLevel level, String message) => logs.add(message),
      ),
    );
    addTearDown(fetch.dispose);

    await fetch.drainPending();

    expect(logs, isNotEmpty);
    expect(logs.where((String line) => line.contains(secret)), isEmpty);
    expect(
      logs,
      contains(contains('request headers=[accept, X-Skip-Touch, authorization, cookie, x-messenger-installation-token, mtls_secret]')),
    );
  });

  test('the batch POST logs the header names, never a value', () async {
    final List<String> logs = <String>[];
    final HttpBatchOutboundTransport batch = HttpBatchOutboundTransport(
      config: HttpBatchOutboundTransportConfig(
        endpoint: Uri.parse('http://127.0.0.1:1/api/v3/batch'),
        registry: kTestEventTypeRegistry,
        headersProvider: () => credentials,
        post: ({required Uri uri, required Map<String, String> headers, required String body, required Duration timeout}) async {
          expect(headers['authorization'], 'Bearer $secret');
          return const HttpBatchPostResponse(statusCode: 200, body: '{"success":true,"timestamp":1}');
        },
        onLog: (LogLevel level, String message) => logs.add(message),
      ),
    );

    await batch.sendBatch(<OutboundEnvelope>[
      const OutboundEnvelope(eventId: 'e-1', type: 'direct_message', recipientAddr: 'r1', encodedPayload: 'p', timestamp: 1),
    ]);

    expect(logs, isNotEmpty);
    expect(logs.where((String line) => line.contains(secret)), isEmpty);
    expect(
      logs,
      contains(contains('request headers=[content-type, accept, authorization, cookie, x-messenger-installation-token, mtls_secret]')),
    );
  });
}
