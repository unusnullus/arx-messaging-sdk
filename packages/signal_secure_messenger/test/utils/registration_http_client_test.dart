import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/utils/registration_http_client.dart';

class _CapturedRequest {
  final String method;
  final String path;
  final Map<String, String> headers;
  final String body;

  _CapturedRequest({required this.method, required this.path, required this.headers, required this.body});
}

class _LoopbackServer {
  final HttpServer _server;
  final List<_CapturedRequest> requests = <_CapturedRequest>[];
  final List<Map<String, dynamic>> challengeBodies = <Map<String, dynamic>>[];

  _LoopbackServer._(this._server);

  static Future<_LoopbackServer> bind(Future<void> Function(_LoopbackServer harness, HttpRequest request) handler) async {
    final HttpServer server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    final _LoopbackServer harness = _LoopbackServer._(server);
    server.listen((HttpRequest request) async {
      final String body = await utf8.decoder.bind(request).join();
      // PRD-317: every enrolment starts with a challenge; answer it here so each
      // test drives only the `/v3/restore` response.
      if (request.uri.path.endsWith('/v3/restore/challenge')) {
        harness.challengeBodies.add(jsonDecode(body) as Map<String, dynamic>);
        request.response.headers.contentType = ContentType.json;
        request.response.write(
          jsonEncode(<String, dynamic>{
            'success': true,
            'data': <String, dynamic>{'nonce': 'n-1', 'message': 'sign me', 'scheme': 'eip712_v1', 'expires_at_ms': 1},
          }),
        );
        await request.response.close();
        return;
      }
      harness.requests.add(
        _CapturedRequest(
          method: request.method,
          path: request.uri.path,
          headers: <String, String>{
            for (final String name in <String>['user-agent', 'accept', 'content-type', 'mtls_secret'])
              if (request.headers.value(name) != null) name: request.headers.value(name)!,
          },
          body: body,
        ),
      );
      await handler(harness, request);
    });
    return harness;
  }

  Uri get baseUri => Uri.parse('http://${_server.address.host}:${_server.port}/api');

  Future<void> close() => _server.close(force: true);
}

Map<String, dynamic> _validCryptoFields() {
  return <String, dynamic>{
    'public_identity_key': 'ID-KEY',
    'public_signed_pre_key': 'SPK',
    'signed_pre_key_signature': 'SIG',
    'signed_pre_key_id': 99,
    'one_time_pre_keys': <Map<String, dynamic>>[
      <String, dynamic>{'id': 1, 'public_key': 'PK1'},
      <String, dynamic>{'id': 2, 'public_key': 'PK2'},
    ],
  };
}

/// Records what it was asked to sign and answers a fixed signature.
final List<Map<String, dynamic>> _signedBodies = <Map<String, dynamic>>[];
({String signature, String? scheme}) _signer(Map<String, dynamic> challenge, Map<String, dynamic> body) {
  _signedBodies.add(Map<String, dynamic>.of(body));
  return (signature: '0xsig-${challenge['nonce']}', scheme: 'eip712_v1');
}

void main() {
  group('RegistrationHttpClient', () {
    group('register — happy path', () {
      test('challenges, then POSTs /v3/restore with translated field names, the signature and the token', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'success': true,
              'data': <String, dynamic>{'username': 'alice', 'access_token': 'tok-1'},
            }),
          );
          await request.response.close();
        });
        addTearDown(harness.close);

        final RegistrationHttpClient client = RegistrationHttpClient(
          baseUri: harness.baseUri,
          apiUserAgentPrefix: 'ARX/',
          appVersion: '1.2.3',
          buildNumber: '7',
          mtlsSecret: 's3cret',
        );
        addTearDown(client.dispose);

        final RegistrationResult result = await client.register(
          publicAddress: '0xABC',
          installationToken: 'install-1',
          signChallenge: _signer,
          cryptoFields: _validCryptoFields(),
          firebaseToken: 'fcm-t',
        );

        expect(result.username, equals('alice'));
        expect(result.accessToken, equals('tok-1'));

        expect(harness.requests, hasLength(1));
        final _CapturedRequest req = harness.requests.first;
        expect(req.method, equals('POST'));
        expect(req.path, equals('/api/v3/restore'));
        expect(harness.challengeBodies, <Map<String, dynamic>>[
          <String, dynamic>{'public_address': '0xABC', 'operation': 'restore'},
        ]);
        expect(req.headers['user-agent'], equals('ARX/1.2.3+7'));
        expect(req.headers['mtls_secret'], equals('s3cret'));
        expect(req.headers['accept'], contains('application/json'));
        expect(req.headers['content-type'], contains('application/json'));

        final Map<String, dynamic> sent = jsonDecode(req.body) as Map<String, dynamic>;
        expect(sent['public_address'], equals('0xABC'));
        expect(sent.containsKey('private_key'), isFalse);
        expect(sent['installation_token'], equals('install-1'));
        expect(sent['challenge_nonce'], equals('n-1'));
        expect(sent['wallet_signature'], equals('0xsig-n-1'));
        expect(sent['signature_scheme'], equals('eip712_v1'));
        // The signer saw the body with the device keys it binds, before the signature was added.
        expect(_signedBodies.last['identity_key'], equals('ID-KEY'));
        expect(_signedBodies.last.containsKey('wallet_signature'), isFalse);
        expect(sent['firebase_registration_token'], equals('fcm-t'));

        // Field-name translation pin (PRD-SSM-01 §A6 — silent drift here
        // would silently break the server contract).
        expect(sent['identity_key'], equals('ID-KEY'));
        expect(sent['signed_prekey'], equals('SPK'));
        expect(sent['signed_prekey_signature'], equals('SIG'));
        expect(sent['signed_prekey_id'], equals(99));

        // Source field names MUST NOT leak through.
        expect(sent.containsKey('public_identity_key'), isFalse);
        expect(sent.containsKey('public_signed_pre_key'), isFalse);
        expect(sent.containsKey('signed_pre_key_signature'), isFalse);
        expect(sent.containsKey('signed_pre_key_id'), isFalse);
        expect(sent.containsKey('one_time_pre_keys'), isFalse);

        // Pre-keys are also re-shaped: {id, public_key} → {id, key}.
        final List<dynamic> prekeys = sent['prekeys'] as List<dynamic>;
        expect(prekeys, hasLength(2));
        expect((prekeys[0] as Map<String, dynamic>)['id'], equals(1));
        expect((prekeys[0] as Map<String, dynamic>)['key'], equals('PK1'));
        expect((prekeys[0] as Map<String, dynamic>).containsKey('public_key'), isFalse);
      });

      test('a signer that refuses the challenge posts no restore', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.statusCode = 500;
          await request.response.close();
        });
        addTearDown(harness.close);
        final RegistrationHttpClient client = RegistrationHttpClient(
          baseUri: harness.baseUri,
          apiUserAgentPrefix: 'ARX/',
          appVersion: '1.2.3',
          buildNumber: '7',
          mtlsSecret: 's3cret',
        );
        addTearDown(client.dispose);

        await expectLater(
          client.register(
            publicAddress: '0xABC',
            installationToken: 'install-1',
            cryptoFields: _validCryptoFields(),
            // e.g. comm_pipe's signRestoreChallengeForBody on an incomplete eip712_v1 challenge.
            signChallenge: (Map<String, dynamic> _, Map<String, dynamic> _) => throw const FormatException('incomplete'),
          ),
          throwsFormatException,
        );
        expect(harness.challengeBodies, hasLength(1));
        expect(harness.requests, isEmpty, reason: 'no /v3/restore after a refused signature');
      });

      test('omits prekeys gracefully when one_time_pre_keys is absent', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'success': true,
              'data': <String, dynamic>{'username': 'u', 'access_token': 't'},
            }),
          );
          await request.response.close();
        });
        addTearDown(harness.close);

        final RegistrationHttpClient client = RegistrationHttpClient(
          baseUri: harness.baseUri,
          apiUserAgentPrefix: 'ARX/',
          appVersion: '1',
          buildNumber: '1',
          mtlsSecret: '',
        );
        addTearDown(client.dispose);

        await client.register(
          publicAddress: '0x',
          installationToken: 'install-1',
          signChallenge: _signer,
          cryptoFields: <String, dynamic>{
            'public_identity_key': 'i',
            'public_signed_pre_key': 's',
            'signed_pre_key_signature': 'sg',
            'signed_pre_key_id': 1,
          },
        );

        final Map<String, dynamic> sent = jsonDecode(harness.requests.first.body) as Map<String, dynamic>;
        expect(sent['prekeys'], isA<List<dynamic>>());
        expect(sent['prekeys'] as List<dynamic>, isEmpty);
      });
    });

    group('error paths', () {
      test('success: false envelope throws RegistrationHttpException with statusCode 0', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(jsonEncode(<String, dynamic>{'success': false, 'data': <String, dynamic>{}}));
          await request.response.close();
        });
        addTearDown(harness.close);

        final RegistrationHttpClient client = _client(harness);
        addTearDown(client.dispose);

        try {
          await client.register(
            publicAddress: 'a',
            installationToken: 'install-1',
            signChallenge: _signer,
            cryptoFields: _validCryptoFields(),
          );
          fail('expected RegistrationHttpException');
        } on RegistrationHttpException catch (e) {
          expect(e.statusCode, equals(0));
          expect(e.body, contains('"success":false'));
        }
      });

      test('non-Map data throws RegistrationHttpException with descriptive body', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(jsonEncode(<String, dynamic>{'success': true, 'data': 'not a map'}));
          await request.response.close();
        });
        addTearDown(harness.close);

        final RegistrationHttpClient client = _client(harness);
        addTearDown(client.dispose);

        try {
          await client.register(
            publicAddress: 'a',
            installationToken: 'install-1',
            signChallenge: _signer,
            cryptoFields: _validCryptoFields(),
          );
          fail('expected RegistrationHttpException');
        } on RegistrationHttpException catch (e) {
          expect(e.body, contains('Response missing data object'));
        }
      });

      test('missing access_token throws RegistrationHttpException with descriptive body', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'success': true,
              'data': <String, dynamic>{'username': 'u'},
            }),
          );
          await request.response.close();
        });
        addTearDown(harness.close);

        final RegistrationHttpClient client = _client(harness);
        addTearDown(client.dispose);

        try {
          await client.register(
            publicAddress: 'a',
            installationToken: 'install-1',
            signChallenge: _signer,
            cryptoFields: _validCryptoFields(),
          );
          fail('expected RegistrationHttpException');
        } on RegistrationHttpException catch (e) {
          expect(e.body, contains('Response missing required fields'));
        }
      });

      test('non-2xx HTTP error includes status and body', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.statusCode = HttpStatus.internalServerError;
          request.response.write('boom');
          await request.response.close();
        });
        addTearDown(harness.close);

        final RegistrationHttpClient client = _client(harness);
        addTearDown(client.dispose);

        try {
          await client.register(
            publicAddress: 'a',
            installationToken: 'install-1',
            signChallenge: _signer,
            cryptoFields: _validCryptoFields(),
          );
          fail('expected RegistrationHttpException');
        } on RegistrationHttpException catch (e) {
          expect(e.statusCode, equals(500));
          expect(e.body, equals('boom'));
        }
      });

      test('RegistrationHttpException.toString matches documented format', () {
        final RegistrationHttpException e = RegistrationHttpException(statusCode: 0, uri: Uri.parse('http://example.com/x'), body: 'oops');
        expect(e.toString(), equals('RegistrationHttpException(0): http://example.com/x — oops'));
      });
    });

    group('baseUri normalization', () {
      test('inserts trailing slash exactly once', () async {
        final _LoopbackServer harness = await _LoopbackServer.bind((_LoopbackServer _, HttpRequest request) async {
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'success': true,
              'data': <String, dynamic>{'username': 'u', 'access_token': 't'},
            }),
          );
          await request.response.close();
        });
        addTearDown(harness.close);

        final Uri noSlash = Uri.parse('http://${harness.baseUri.host}:${harness.baseUri.port}/api');
        final RegistrationHttpClient client = RegistrationHttpClient(
          baseUri: noSlash,
          apiUserAgentPrefix: 'A',
          appVersion: '1',
          buildNumber: '1',
          mtlsSecret: '',
        );
        addTearDown(client.dispose);

        await client.register(
          publicAddress: 'a',
          installationToken: 'install-1',
          signChallenge: _signer,
          cryptoFields: _validCryptoFields(),
        );

        expect(harness.requests.first.path, equals('/api/v3/restore'));
      });
    });

    group('dispose', () {
      test('is idempotent', () {
        final RegistrationHttpClient client = RegistrationHttpClient(
          baseUri: Uri.parse('http://localhost:1/api'),
          apiUserAgentPrefix: 'A',
          appVersion: '1',
          buildNumber: '1',
          mtlsSecret: '',
        );
        client.dispose();
        client.dispose();
      });
    });
  });
}

RegistrationHttpClient _client(_LoopbackServer harness) {
  return RegistrationHttpClient(baseUri: harness.baseUri, apiUserAgentPrefix: 'ARX/', appVersion: '1.0', buildNumber: '1', mtlsSecret: 'x');
}
