import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/utils/pre_key_http_client.dart';

/// Snapshot of every request the loopback server received. Lets each
/// test assert the path, method, headers, and body the client produced
/// without coupling to dart:io's mutable types.
class _CapturedRequest {
  final String method;
  final String path;
  final Map<String, String> headers;
  final String body;
  final String? auth;

  _CapturedRequest({required this.method, required this.path, required this.headers, required this.body, required this.auth});
}

/// Minimal loopback HTTP server harness. Each test installs a handler
/// that builds the response and adds the captured request to a list
/// the test inspects.
class _LoopbackServer {
  final HttpServer _server;
  final List<_CapturedRequest> requests = <_CapturedRequest>[];

  _LoopbackServer._(this._server);

  static Future<_LoopbackServer> bind(Future<void> Function(_LoopbackServer harness, HttpRequest request) handler) async {
    final HttpServer server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    final _LoopbackServer harness = _LoopbackServer._(server);
    server.listen((HttpRequest request) async {
      final String body = await utf8.decoder.bind(request).join();
      harness.requests.add(
        _CapturedRequest(
          method: request.method,
          path: request.uri.path,
          headers: <String, String>{
            for (final String name in <String>['authorization', 'accept', 'content-type'])
              if (request.headers.value(name) != null) name: request.headers.value(name)!,
          },
          body: body,
          auth: request.headers.value('authorization'),
        ),
      );
      await handler(harness, request);
    });
    return harness;
  }

  Uri get baseUri => Uri.parse('http://${_server.address.host}:${_server.port}/api');

  Future<void> close() => _server.close(force: true);
}

void main() {
  group('PreKeyHttpClient', () {
    group('fetchPreKeys', () {
      test('GETs the documented path with Bearer auth and parses the envelope', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'status': 200,
              'success': true,
              'data': <String, dynamic>{
                'identity_key': 'id-key-b64',
                'signed_prekey': 'spk-b64',
                'signed_prekey_signature': 'sig-b64',
                'signed_prekey_id': 11,
                'prekey': 'otpk-b64',
                'prekey_id': 222,
              },
            }),
          );
          await request.response.close();
        });
        addTearDown(harness.close);

        final PreKeyHttpClient client = PreKeyHttpClient(baseUri: harness.baseUri, accessTokenProvider: () async => 'tok-1');
        addTearDown(client.dispose);

        final RemotePreKeyData data = await client.fetchPreKeys('alice');

        expect(harness.requests, hasLength(1));
        expect(harness.requests.first.method, equals('GET'));
        expect(harness.requests.first.path, equals('/api/v3/user/alice/prekey'));
        expect(harness.requests.first.auth, equals('Bearer tok-1'));

        expect(data.publicIdentityKey, equals('id-key-b64'));
        expect(data.publicSignedPreKey, equals('spk-b64'));
        expect(data.signedPreKeySignature, equals('sig-b64'));
        expect(data.signedPreKeyId, equals(11));
        expect(data.publicOneTimePreKey, equals('otpk-b64'));
        expect(data.oneTimePreKeyId, equals(222));
      });

      test('carries the wallet binding, and none when the bundle has null', () async {
        final Map<String, dynamic> typedData = <String, dynamic>{
          'domain': <String, dynamic>{'name': 'ARX Messenger', 'version': '1'},
          'message': <String, dynamic>{'operation': 'restore'},
        };
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer server, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'success': true,
              'data': <String, dynamic>{
                'identity_key': 'id',
                'signed_prekey': 'spk',
                'signed_prekey_signature': 'sig',
                'signed_prekey_id': 1,
                'binding': server.requests.length == 1
                    ? <String, dynamic>{'scheme': 'eip712_v1', 'payload': typedData, 'signature': '0xab'}
                    : null,
              },
            }),
          );
          await request.response.close();
        });
        addTearDown(harness.close);

        final PreKeyHttpClient client = PreKeyHttpClient(baseUri: harness.baseUri, accessTokenProvider: () async => '');
        addTearDown(client.dispose);

        final PeerDeviceBinding binding = (await client.fetchPreKeys('bob')).binding!;
        expect(binding.scheme, 'eip712_v1');
        expect(jsonDecode(binding.payload), typedData);
        expect(binding.signature, '0xab');
        expect((await client.fetchPreKeys('bob')).binding, isNull);
      });

      test('a malformed binding is kept as an invalid one, not dropped', () {
        expect(PeerDeviceBinding.fromJson('garbage')!.scheme, isEmpty);
        expect(PeerDeviceBinding.fromJson(<String, dynamic>{'scheme': 'eip712_v1'})!.signature, isEmpty);
      });

      test('omits one-time pre-key fields when absent', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'success': true,
              'data': <String, dynamic>{
                'identity_key': 'id',
                'signed_prekey': 'spk',
                'signed_prekey_signature': 'sig',
                'signed_prekey_id': 1,
              },
            }),
          );
          await request.response.close();
        });
        addTearDown(harness.close);

        final PreKeyHttpClient client = PreKeyHttpClient(baseUri: harness.baseUri, accessTokenProvider: () async => '');
        addTearDown(client.dispose);

        final RemotePreKeyData data = await client.fetchPreKeys('bob');

        expect(data.publicOneTimePreKey, isNull);
        expect(data.oneTimePreKeyId, isNull);
      });

      test('URL-encodes the peerId path segment', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'success': true,
              'data': <String, dynamic>{
                'identity_key': 'id',
                'signed_prekey': 'spk',
                'signed_prekey_signature': 'sig',
                'signed_prekey_id': 1,
              },
            }),
          );
          await request.response.close();
        });
        addTearDown(harness.close);

        final PreKeyHttpClient client = PreKeyHttpClient(baseUri: harness.baseUri, accessTokenProvider: () async => 't');
        addTearDown(client.dispose);

        await client.fetchPreKeys('alice/with slash');

        expect(harness.requests.first.path, equals('/api/v3/user/alice%2Fwith%20slash/prekey'));
      });
    });

    group('uploadPreKeys', () {
      test('POSTs JSON body with prekeys array using server field names', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.statusCode = HttpStatus.ok;
          await request.response.close();
        });
        addTearDown(harness.close);

        final PreKeyHttpClient client = PreKeyHttpClient(baseUri: harness.baseUri, accessTokenProvider: () async => 'tok-2');
        addTearDown(client.dispose);

        await client.uploadPreKeys(
          const PreKeyBatchPayload(
            preKeys: <OneTimePreKeyEntry>[
              OneTimePreKeyEntry(id: 7, publicKey: 'pk-7'),
              OneTimePreKeyEntry(id: 8, publicKey: 'pk-8'),
            ],
          ),
        );

        expect(harness.requests, hasLength(1));
        expect(harness.requests.first.method, equals('POST'));
        expect(harness.requests.first.path, equals('/api/v3/user/prekeys'));
        expect(harness.requests.first.headers['content-type'], contains('application/json'));
        expect(harness.requests.first.auth, equals('Bearer tok-2'));

        final Map<String, dynamic> sent = jsonDecode(harness.requests.first.body) as Map<String, dynamic>;
        expect(sent['prekeys'], isA<List<dynamic>>());
        final List<dynamic> entries = sent['prekeys'] as List<dynamic>;
        expect(entries, hasLength(2));
        expect((entries[0] as Map<String, dynamic>)['id'], equals(7));
        expect((entries[0] as Map<String, dynamic>)['key'], equals('pk-7'));
      });
    });

    group('baseUri normalization', () {
      test('inserts a trailing slash exactly once', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'success': true,
              'data': <String, dynamic>{
                'identity_key': 'id',
                'signed_prekey': 'spk',
                'signed_prekey_signature': 'sig',
                'signed_prekey_id': 1,
              },
            }),
          );
          await request.response.close();
        });
        addTearDown(harness.close);

        // baseUri without trailing slash. The client must still hit
        // /api/v3/... — not /apiv3/... and not /api//v3/....
        final Uri noSlash = Uri.parse('http://${harness.baseUri.host}:${harness.baseUri.port}/api');
        final PreKeyHttpClient client = PreKeyHttpClient(baseUri: noSlash, accessTokenProvider: () async => 't');
        addTearDown(client.dispose);

        await client.fetchPreKeys('alice');
        expect(harness.requests.first.path, equals('/api/v3/user/alice/prekey'));
      });

      test('preserves an existing trailing slash without adding another', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'success': true,
              'data': <String, dynamic>{
                'identity_key': 'id',
                'signed_prekey': 'spk',
                'signed_prekey_signature': 'sig',
                'signed_prekey_id': 1,
              },
            }),
          );
          await request.response.close();
        });
        addTearDown(harness.close);

        final Uri withSlash = Uri.parse('http://${harness.baseUri.host}:${harness.baseUri.port}/api/');
        final PreKeyHttpClient client = PreKeyHttpClient(baseUri: withSlash, accessTokenProvider: () async => 't');
        addTearDown(client.dispose);

        await client.fetchPreKeys('alice');
        expect(harness.requests.first.path, equals('/api/v3/user/alice/prekey'));
      });
    });

    group('error paths', () {
      test('non-2xx response throws PreKeyHttpException with status, uri, body', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.statusCode = HttpStatus.unauthorized;
          request.response.write('not authorized');
          await request.response.close();
        });
        addTearDown(harness.close);

        final PreKeyHttpClient client = PreKeyHttpClient(baseUri: harness.baseUri, accessTokenProvider: () async => 'tok');
        addTearDown(client.dispose);

        try {
          await client.fetchPreKeys('alice');
          fail('expected PreKeyHttpException');
        } on PreKeyHttpException catch (e) {
          expect(e.statusCode, equals(401));
          expect(e.body, equals('not authorized'));
          expect(e.uri.path, equals('/api/v3/user/alice/prekey'));
        }
      });

      test('PreKeyHttpException.toString matches the documented format', () {
        final PreKeyHttpException e = PreKeyHttpException(statusCode: 500, uri: Uri.parse('http://example.com/x'), body: 'oops');
        expect(e.toString(), equals('PreKeyHttpException(500): http://example.com/x — oops'));
      });
    });

    group('dispose', () {
      test('is idempotent — second call is a no-op', () {
        final PreKeyHttpClient client = PreKeyHttpClient(baseUri: Uri.parse('http://localhost:1/api'), accessTokenProvider: () async => '');
        // Force lazy HttpClient creation by triggering one request, but
        // since we haven't issued any, dispose should still be safe.
        client.dispose();
        client.dispose(); // no throw
      });
    });
  });
}
