import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import '../../tools/test/config/live_integration_config.dart';
import '../../tools/utils/test_account_pool.dart';
import '../../tools/utils/tool_event_types.dart';

LiveIntegrationConfig _config({
  List<TestAccount> pool = const <TestAccount>[],
  bool allowRegistration = false,
  bool multiDeviceSendEnabled = false,
}) => LiveIntegrationConfig(
  enabled: true,
  verboseLogs: false,
  baseUrl: 'https://signal.example.test/api',
  outboundEndpoint: 'https://signal.example.test/api/v3/batch',
  pusherHost: 'pusher.example.test',
  pusherScheme: 'wss',
  pusherPort: 443,
  pusherKey: 'k',
  pusherAuthEndpoint: 'https://signal.example.test/api/v3/pusher-auth',
  apiUserAgentPrefix: 'p:v',
  appVersion: '0.0.0',
  buildNumber: '0',
  mtlsSecret: 's',
  activityTimeoutMs: 1,
  pongTimeoutMs: 1,
  connectionTimeoutSeconds: 1,
  ackTimeoutSeconds: 1,
  receiveTimeoutSeconds: 1,
  testAccounts: pool,
  allowRegistration: allowRegistration,
  multiDeviceSendEnabled: multiDeviceSendEnabled,
);

RegisteredIdentity _identity({String? installationToken}) => RegisteredIdentity(
  mode: TokenRegistrationMode.restore,
  baseUrl: 'https://test.invalid/api',
  publicAddress: 'account',
  privateKey: 'synthetic',
  username: 'test',
  accessToken: 'synthetic-bearer',
  walletGenerated: false,
  installationToken: installationToken,
);

void main() {
  group('live device routing', () {
    test('live opt-in requires an explicit server flag snapshot', () {
      for (final String? value in <String?>[null, '', '1', 'TRUE', 'unknown']) {
        expect(
          () => LiveIntegrationConfig.fromEnvironment(
            environment: <String, String>{
              'COMM_PIPE_RUN_LIVE_INTEGRATION': '1',
              if (value != null) 'COMM_PIPE_MULTI_DEVICE_SEND_ENABLED': value,
            },
          ),
          throwsStateError,
        );
      }
      for (final bool enabled in <bool>[true, false]) {
        final config = LiveIntegrationConfig.fromEnvironment(
          environment: <String, String>{'COMM_PIPE_RUN_LIVE_INTEGRATION': '1', 'COMM_PIPE_MULTI_DEVICE_SEND_ENABLED': '$enabled'},
        );
        expect(config.multiDeviceSendEnabled, enabled);
      }
      expect(LiveIntegrationConfig.fromEnvironment(environment: <String, String>{}).enabled, isFalse);
    });

    test('channel, recipient and reconnect use the enrolled device, legacy stays bare', () {
      final identity = _identity(installationToken: 'enrolled-device');
      for (final bool enabled in <bool>[true, false]) {
        final config = _config(multiDeviceSendEnabled: enabled);
        final expectedChannel = enabled ? 'private-messages.account.enrolled-device' : 'private-messages.account';
        expect(config.destinationFor(identity), enabled ? 'account::enrolled-device' : 'account');
        for (final bool reconnect in <bool>[false, true]) {
          final pipe = buildPipeConfig(
            logTag: 'fixture',
            dbPath: 'fixture.sqlite',
            walletpub: identity.publicAddress,
            authBearerToken: identity.accessToken,
            installationToken: identity.installationToken,
            config: config,
            deleteExistingDb: !reconnect,
          );
          expect(pipe.pusherConfig.channelName, expectedChannel);
        }
      }
    });

    test('enabled device routing rejects missing token instead of using a bare account', () {
      for (final String? token in <String?>[null, '']) {
        final identity = _identity(installationToken: token);
        final config = _config(multiDeviceSendEnabled: true);
        expect(() => config.destinationFor(identity), throwsStateError);
        expect(() => config.inboundChannelName(identity.publicAddress, token), throwsStateError);
        expect(_config().destinationFor(identity), 'account');
      }
    });
  });

  const TestAccount a = TestAccount(
    privateKey: '4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318',
    installationToken: 'ab12000000000000000000000000000000000000000000000000000000000000',
  );
  const TestAccount b = TestAccount(
    privateKey: '0000000000000000000000000000000000000000000000000000000000000001',
    installationToken: 'cd34000000000000000000000000000000000000000000000000000000000000',
  );

  test('unit test configuration uses reserved hosts for every endpoint', () {
    final LiveIntegrationConfig config = _config();
    expect(<String>[
      Uri.parse(config.baseUrl).host,
      Uri.parse(config.outboundEndpoint).host,
      config.pusherHost,
      Uri.parse(config.pusherAuthEndpoint).host,
    ], everyElement(endsWith('.test')));
  });

  group('LiveIntegrationConfig.requestForSlot (AM-3361)', () {
    test('a pool slot signs in to that account: restore, its pinned token, its wallet', () {
      final RegistrationRequest request = _config(pool: <TestAccount>[a, b]).requestForSlot(1);

      expect(request.mode, TokenRegistrationMode.restore);
      expect(request.generateWallet, isFalse);
      expect(request.privateKey, b.privateKey);
      expect(request.publicAddress, b.publicAddress);
      expect(request.installationToken, b.installationToken);
      expect(request.deviceName, kTestAccountDeviceName);
    });

    test('with a pool, never registers, even when registration is allowed', () {
      final RegistrationRequest request = _config(pool: <TestAccount>[a], allowRegistration: true).requestForSlot(0);
      expect(request.mode, TokenRegistrationMode.restore);
    });

    test('a slot past the pool throws instead of registering', () {
      expect(() => _config(pool: <TestAccount>[a]).requestForSlot(1), throwsStateError);
    });

    test('no pool and no opt-in throws instead of registering', () {
      expect(() => _config().requestForSlot(0), throwsStateError);
    });

    test('no pool with COMM_PIPE_ALLOW_REGISTER registers a fresh wallet', () {
      final RegistrationRequest request = _config(allowRegistration: true).requestForSlot(0);
      expect(request.mode, TokenRegistrationMode.register);
      expect(request.generateWallet, isTrue);
    });
  });

  group('run id (AM-3361)', () {
    Envelope envelope(Map<String, dynamic> payload) =>
        Envelope(id: 'e', type: ToolEventTypes.directMessage, payload: payload, timestamp: 0);

    test('isFromRun keeps this run only', () {
      final String run = newTestRunId();
      expect(isFromRun(envelope(<String, dynamic>{'run_id': run}), run), isTrue);
      expect(isFromRun(envelope(<String, dynamic>{'run_id': newTestRunId()}), run), isFalse);
      expect(isFromRun(envelope(<String, dynamic>{'msg_index': 0}), run), isFalse);
    });

    test('run ids differ', () {
      expect(<String>{for (int i = 0; i < 50; i++) newTestRunId()}, hasLength(50));
    });
  });

  group('productionRegistrationRefusal (AM-3361)', () {
    test('refuses production unless COMM_PIPE_ALLOW_REGISTER=1', () {
      expect(productionRegistrationRefusal('https://signal.arx.pro/api', environment: <String, String>{}), isNotNull);
      expect(
        productionRegistrationRefusal('https://signal.arx.pro/api', environment: <String, String>{'COMM_PIPE_ALLOW_REGISTER': '1'}),
        isNull,
      );
      expect(productionRegistrationRefusal('https://dev2.example.org/api', environment: <String, String>{}), isNull);
    });
  });
}
