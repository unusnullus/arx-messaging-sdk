import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:crypto/crypto.dart';

import 'package:arx_signal_rust/arx_signal_rust.dart' show initArxSignalRust;
import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';
import 'package:web3dart/web3dart.dart';

void main() {
  setUpAll(initArxSignalRust);

  group('WalletRegistrationUtil', () {
    const WalletRegistrationUtil util = WalletRegistrationUtil();

    test('resolveWallet returns provided wallet when both fields exist', () async {
      final WalletIdentity wallet = await util.resolveWallet(generateWallet: false, publicAddress: '0xABC', privateKey: 'deadbeef');

      expect(wallet.publicAddress, '0xABC');
      expect(wallet.privateKey, 'deadbeef');
      expect(wallet.generated, isFalse);
    });

    test('resolveWallet generates wallet when requested', () async {
      final WalletIdentity wallet = await util.resolveWallet(generateWallet: true);

      expect(wallet.generated, isTrue);
      expect(wallet.publicAddress, startsWith('0x'));
      expect(wallet.privateKey.length, 64);
    });

    test('buildRegisterRequest includes signal keys and hashed private key', () {
      const WalletIdentity wallet = WalletIdentity(publicAddress: '0xABC', privateKey: 'my_private_key', generated: false);

      final Map<String, dynamic> request = util.buildRegisterRequest(wallet: wallet, firebaseToken: 'fcm-token');

      expect(request['public_address'], '0xABC');
      expect(request['private_key'], isNot('my_private_key'));
      expect(request['installation_token'], isA<String>());
      expect((request['installation_token'] as String).length, 64);
      expect(request['identity_key'], isA<String>());
      expect(request['signed_prekey'], isA<String>());
      expect(request['signed_prekey_signature'], isA<String>());
      expect(request['prekeys'], isA<List<dynamic>>());
      expect((request['prekeys'] as List<dynamic>).length, 100);
      // AM-1809: Rust libsignal keys keep the wire shape: 33-byte public keys
      // with the 0x05 type byte, a 64-byte XEdDSA signature, ids from 0.
      for (final String key in <String>[request['identity_key'] as String, request['signed_prekey'] as String]) {
        final Uint8List bytes = base64Decode(key);
        expect(bytes.length, 33);
        expect(bytes.first, 5);
      }
      expect(base64Decode(request['signed_prekey_signature'] as String).length, 64);
      final List<dynamic> prekeys = request['prekeys'] as List<dynamic>;
      expect((prekeys.first as Map<String, dynamic>)['id'], 0);
      expect(base64Decode((prekeys.first as Map<String, dynamic>)['key'] as String).length, 33);
    });

    test('buildRegisterRequest without a challenge keeps the legacy private_key and mints a token', () {
      const WalletIdentity wallet = WalletIdentity(publicAddress: '0xABC', privateKey: 'k', generated: false);

      final Map<String, dynamic> request = util.buildRegisterRequest(wallet: wallet);

      expect(request.containsKey('private_key'), isTrue);
      expect(request.containsKey('challenge_nonce'), isFalse);
      expect(request.containsKey('wallet_signature'), isFalse);
      expect(request.containsKey('device_name'), isFalse);
      expect(request['installation_token'], isNot(util.buildRegisterRequest(wallet: wallet)['installation_token']));
    });

    test('register returns typed registration details', () async {
      final HttpServer server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      addTearDown(() => server.close(force: true));

      final List<String> paths = <String>[];
      server.listen((HttpRequest request) async {
        expect(request.method, 'POST');
        paths.add(request.uri.path);
        request.response.headers.contentType = ContentType.json;
        request.response.write(
          jsonEncode(<String, dynamic>{
            'success': true,
            'data': request.uri.path == '/api/v3/restore/challenge'
                ? <String, dynamic>{'nonce': '1' * 64, 'message': 'sign me'}
                : <String, dynamic>{'registration_id': 'reg-1', 'username': 'u1', 'access_token': 'token-1'},
          }),
        );
        await request.response.close();
      });

      final TokenRegistrationDetails details = await util.register(
        baseUrl: 'http://${server.address.host}:${server.port}/api',
        mode: TokenRegistrationMode.register,
        apiUserAgentPrefix: 'test-prefix:v',
        appVersion: '0.0.0',
        buildNumber: '0',
        mtlsSecret: 'secret',
        generateWallet: false,
        publicAddress: '0x0000000000000000000000000000000000000abc',
        privateKey:
            '4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318', // gitleaks:allow — PRD-317 golden vector (public Hardhat test key / synthetic)
        firebaseToken: 'fcm',
      );

      // PRD-317: `/v3/register` is gone; a first enrolment is a signed restore of an unknown address.
      expect(paths, <String>['/api/v3/restore/challenge', '/api/v3/restore']);
      expect(details.mode, TokenRegistrationMode.register);
      expect(details.username, 'u1');
      expect(details.accessToken, 'token-1');
      expect(details.wallet.generated, isFalse);
      expect(details.wallet.publicAddress, '0x0000000000000000000000000000000000000abc');
    });

    test('register throws typed exception on non-json response', () async {
      final HttpServer server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      addTearDown(() => server.close(force: true));

      server.listen((HttpRequest request) async {
        request.response.statusCode = 500;
        request.response.write('not-json');
        await request.response.close();
      });

      await expectLater(
        () => util.register(
          baseUrl: 'http://${server.address.host}:${server.port}/api',
          mode: TokenRegistrationMode.register,
          apiUserAgentPrefix: 'test-prefix:v',
          appVersion: '0.0.0',
          buildNumber: '0',
          mtlsSecret: 'secret',
          generateWallet: false,
          publicAddress: '0xABC',
          privateKey: 'deadbeef',
        ),
        throwsA(isA<TokenRegistrationException>()),
      );
    });

    group('restore (AM-3361)', () {
      const String privateKey =
          '4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318'; // gitleaks:allow — PRD-317 golden vector (public Hardhat test key / synthetic)
      final String address = addressOfPrivateKey(privateKey);
      const String pinnedToken = 'ab12000000000000000000000000000000000000000000000000000000000000';

      test('signPersonalMessageHex is an EIP-191 signature the wallet address recovers from', () {
        const String message = 'ARX restore\nnonce: 42';
        final String signature = signPersonalMessageHex(privateKeyHex: privateKey, message: message);

        expect(signature, matches(RegExp(r'^0x[0-9a-f]{128}1[bc]$')));
        final Uint8List bytes = hexToBytes(signature);
        final Uint8List payload = Uint8List.fromList(utf8.encode(message));
        final Uint8List hash = keccak256(
          Uint8List.fromList(<int>[...ascii.encode('\u0019Ethereum Signed Message:\n${payload.length}'), ...payload]),
        );
        final Uint8List publicKey = ecRecover(
          hash,
          MsgSignature(bytesToUnsignedInt(bytes.sublist(0, 32)), bytesToUnsignedInt(bytes.sublist(32, 64)), bytes[64]),
        );
        final String recovered = publicKeyToAddress(publicKey).map((int b) => b.toRadixString(16).padLeft(2, '0')).join();
        expect('0x$recovered', address.toLowerCase());
      });

      test('signRestoreDeviceHex signs the PRD-317 golden vector to the backend signature', () {
        Uint8List key(int first) => Uint8List.fromList(<int>[0x05, ...List<int>.generate(32, (int i) => first + i)]);
        final String signature = signRestoreDeviceHex(
          privateKeyHex:
              'ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80', // gitleaks:allow — PRD-317 golden vector (public Hardhat test key / synthetic)
          publicAddress: '0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266',
          challenge: const RestoreChallenge(
            nonce: 'a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90',
            message: 'unused',
            scheme: restoreDeviceBindingScheme,
            expiresAtMs: 1792998480000,
            typedDataDomain: <String, dynamic>{'name': 'ARX Messenger', 'version': '1'},
          ),
          installationToken:
              '9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08', // gitleaks:allow — PRD-317 golden vector (public Hardhat test key / synthetic)
          identityKey: key(0x01),
          signedPrekeyId: 1,
          signedPrekey: key(0x21),
        );

        expect(
          signature,
          '0xf474077147d74ef536394a8735c943d6a7ae161adebddc10778f5d284fddede12098359d85aea5b9447743b330c469c17f1820cc7a2efe17227520fb6f37a1e81b',
        );
      });

      // AM-1809 — the eip712_v2 golden vector of api-v3-kyber-prekeys.md: the v1 fixture plus a
      // Kyber last-resort key, asserted on the backend in restore_binding.rs.
      test('signRestoreDeviceHex signs the eip712_v2 golden vector to the backend signature', () {
        Uint8List key(int first) => Uint8List.fromList(<int>[0x05, ...List<int>.generate(32, (int i) => first + i)]);
        final Uint8List kyber = Uint8List.fromList(<int>[0x08, ...List<int>.generate(1568, (int i) => i % 256)]);
        expect(
          sha256.convert(kyber).toString(),
          'acef7b5d142b850579930771d304d2f8b12befd160fbccf5cc36c27461ec6303',
          reason: 'kyberLastResortPrekeyHash covers the type byte',
        );
        final String signature = signRestoreDeviceHex(
          privateKeyHex:
              'ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80', // gitleaks:allow — PRD-317 golden vector (public Hardhat test key / synthetic)
          publicAddress: '0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266',
          challenge: const RestoreChallenge(
            nonce: 'a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90',
            message: 'unused',
            scheme: restoreDeviceBindingScheme,
            expiresAtMs: 1792998480000,
            // The challenge still advertises the v1 domain; v2 signs under version "2".
            typedDataDomain: <String, dynamic>{'name': 'ARX Messenger', 'version': '1'},
          ),
          installationToken:
              '9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08', // gitleaks:allow — PRD-317 golden vector (public Hardhat test key / synthetic)
          identityKey: key(0x01),
          signedPrekeyId: 1,
          signedPrekey: key(0x21),
          kyberLastResortPrekeyId: 16777215,
          kyberLastResortPrekey: kyber,
        );

        expect(
          signature,
          '0x84fd37ea9349c723153a7207a3524bddac29c0bae5d9843ec21d1914f8eb99975f9e7519b13e8e31cbcc36ae728fd1e120f95f7015d6e37587487170a1e8c1c61c',
        );
      });

      test('an eip712_v1 challenge binds the device keys and sends signature_scheme', () async {
        final HttpServer server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
        addTearDown(() => server.close(force: true));
        Map<String, dynamic>? restoreBody;
        server.listen((HttpRequest request) async {
          final Map<String, dynamic> body = jsonDecode(await utf8.decoder.bind(request).join()) as Map<String, dynamic>;
          request.response.headers.contentType = ContentType.json;
          if (request.uri.path == '/api/v3/restore/challenge') {
            request.response.write(
              jsonEncode(<String, dynamic>{
                'success': true,
                'data': <String, dynamic>{
                  'nonce': '3' * 64,
                  'message': 'sign me',
                  'expires_at_ms': 1792998480000,
                  'scheme': 'eip712_v1',
                  'typed_data_domain': <String, dynamic>{'name': 'ARX Messenger', 'version': '1'},
                },
              }),
            );
          } else {
            restoreBody = body;
            request.response.write(
              jsonEncode(<String, dynamic>{
                'success': true,
                'data': <String, dynamic>{'username': 'u1', 'access_token': 'token-1'},
              }),
            );
          }
          await request.response.close();
        });

        await util.register(
          baseUrl: 'http://${server.address.host}:${server.port}/api',
          mode: TokenRegistrationMode.restore,
          apiUserAgentPrefix: 'test-prefix:v',
          appVersion: '0.0.0',
          buildNumber: '0',
          mtlsSecret: 'secret',
          generateWallet: false,
          publicAddress: address,
          privateKey: privateKey,
          installationToken: pinnedToken,
        );

        expect(restoreBody!['signature_scheme'], 'eip712_v1');
        expect(restoreBody!.containsKey('private_key'), isFalse);
        // The signature covers exactly the keys this body carries.
        final String expected = signRestoreDeviceHex(
          privateKeyHex: privateKey,
          publicAddress: address,
          challenge: RestoreChallenge(
            nonce: '3' * 64,
            message: 'sign me',
            scheme: 'eip712_v1',
            expiresAtMs: 1792998480000,
            typedDataDomain: const <String, dynamic>{'name': 'ARX Messenger', 'version': '1'},
          ),
          installationToken: pinnedToken,
          identityKey: base64Decode(restoreBody!['identity_key'] as String),
          signedPrekeyId: restoreBody!['signed_prekey_id'] as int,
          signedPrekey: base64Decode(restoreBody!['signed_prekey'] as String),
        );
        expect(restoreBody!['wallet_signature'], expected);
      });

      test('an eip712_v1 challenge without its EIP-712 inputs fails before any restore is sent', () async {
        final HttpServer server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
        addTearDown(() => server.close(force: true));
        final List<String> paths = <String>[];
        server.listen((HttpRequest request) async {
          paths.add(request.uri.path);
          request.response.headers.contentType = ContentType.json;
          request.response.write(
            jsonEncode(<String, dynamic>{
              'success': true,
              // Advertises the device binding but omits expires_at_ms and typed_data_domain.
              'data': <String, dynamic>{'nonce': '4' * 64, 'message': 'sign me', 'scheme': 'eip712_v1'},
            }),
          );
          await request.response.close();
        });

        await expectLater(
          () => util.register(
            baseUrl: 'http://${server.address.host}:${server.port}/api',
            mode: TokenRegistrationMode.restore,
            apiUserAgentPrefix: 'test-prefix:v',
            appVersion: '0.0.0',
            buildNumber: '0',
            mtlsSecret: 'secret',
            generateWallet: false,
            publicAddress: address,
            privateKey: privateKey,
          ),
          throwsA(isA<TokenRegistrationException>()),
        );
        expect(paths, <String>['/api/v3/restore/challenge'], reason: 'never downgraded to an EIP-191 restore');
      });

      test('signRestoreChallengeForBody refuses an incomplete eip712_v1 challenge instead of signing EIP-191', () {
        expect(
          () => signRestoreChallengeForBody(
            privateKeyHex: privateKey,
            publicAddress: address,
            challengeData: <String, dynamic>{'nonce': '4' * 64, 'message': 'sign me', 'scheme': 'eip712_v1'},
            restoreBody: <String, dynamic>{},
          ),
          throwsFormatException,
        );
      });

      test('restore signs the server challenge, keeps the pinned token and sends no private_key', () async {
        final HttpServer server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
        addTearDown(() => server.close(force: true));
        final List<String> paths = <String>[];
        Map<String, dynamic>? challengeBody;
        Map<String, dynamic>? restoreBody;

        server.listen((HttpRequest request) async {
          paths.add(request.uri.path);
          final Map<String, dynamic> body = jsonDecode(await utf8.decoder.bind(request).join()) as Map<String, dynamic>;
          request.response.headers.contentType = ContentType.json;
          if (request.uri.path == '/api/v3/restore/challenge') {
            challengeBody = body;
            request.response.write(
              jsonEncode(<String, dynamic>{
                'success': true,
                'data': <String, dynamic>{'nonce': 'n-1', 'message': 'sign me', 'expires_at': '2026-10-15T00:00:00Z'},
              }),
            );
          } else {
            restoreBody = body;
            request.response.write(
              jsonEncode(<String, dynamic>{
                'success': true,
                'data': <String, dynamic>{'username': 'u1', 'access_token': 'token-1'},
              }),
            );
          }
          await request.response.close();
        });

        final TokenRegistrationDetails details = await util.register(
          baseUrl: 'http://${server.address.host}:${server.port}/api',
          mode: TokenRegistrationMode.restore,
          apiUserAgentPrefix: 'test-prefix:v',
          appVersion: '0.0.0',
          buildNumber: '0',
          mtlsSecret: 'secret',
          generateWallet: false,
          publicAddress: address,
          privateKey: privateKey,
          installationToken: pinnedToken,
          deviceName: 'ci',
        );

        expect(paths, <String>['/api/v3/restore/challenge', '/api/v3/restore']);
        expect(challengeBody, <String, dynamic>{'public_address': address, 'operation': 'restore'});
        expect(restoreBody!['challenge_nonce'], 'n-1');
        expect(restoreBody!['wallet_signature'], signPersonalMessageHex(privateKeyHex: privateKey, message: 'sign me'));
        expect(restoreBody!.containsKey('private_key'), isFalse);
        expect(restoreBody!['installation_token'], pinnedToken);
        expect(restoreBody!['device_name'], 'ci');
        expect(details.accessToken, 'token-1');
      });

      test('a refused challenge throws before any restore is sent', () async {
        final HttpServer server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
        addTearDown(() => server.close(force: true));
        final List<String> paths = <String>[];
        server.listen((HttpRequest request) async {
          paths.add(request.uri.path);
          request.response.statusCode = 429;
          request.response.headers.contentType = ContentType.json;
          request.response.write(jsonEncode(<String, dynamic>{'success': false}));
          await request.response.close();
        });

        await expectLater(
          () => util.register(
            baseUrl: 'http://${server.address.host}:${server.port}/api',
            mode: TokenRegistrationMode.restore,
            apiUserAgentPrefix: 'test-prefix:v',
            appVersion: '0.0.0',
            buildNumber: '0',
            mtlsSecret: 'secret',
            generateWallet: false,
            publicAddress: address,
            privateKey: privateKey,
          ),
          throwsA(isA<TokenRegistrationException>().having((TokenRegistrationException e) => e.statusCode, 'statusCode', 429)),
        );
        expect(paths, <String>['/api/v3/restore/challenge']);
      });
    });
  });
}
