#!/usr/bin/env dart

import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' hide CommPipeConfig;

import 'drivers/comm_rx_driver.dart';
import 'pipe_factory.dart';
import 'utils/comm_config.dart';
import 'utils/test_account_pool.dart' show productionRegistrationRefusal;
import 'utils/dev_defaults.dart';

void main(List<String> args) async {
  if (hasHelpFlag(args)) {
    _printUsage();
    return;
  }
  final parsed = parseArgs(args);
  void logFn(String message) => stdout.writeln('[comm_rx] $message');

  // 1. Wallet
  logFn('generating wallet...');
  const WalletRegistrationUtil walletUtil = WalletRegistrationUtil();
  final WalletIdentity wallet = await walletUtil.resolveWallet(generateWallet: true);
  logFn('wallet=${wallet.publicAddress}');

  // 2. Register with server to obtain access token
  final String baseUrl = parsed['base-url'] ?? kDefaultBaseUrl;
  final String? refusal = productionRegistrationRefusal(baseUrl);
  if (refusal != null) {
    stderr.writeln('[comm_rx] $refusal');
    exitCode = 64;
    return;
  }
  logFn('registering with server at $baseUrl...');
  final TokenRegistrationDetails regResult = await walletUtil.register(
    baseUrl: baseUrl,
    mode: TokenRegistrationMode.register,
    apiUserAgentPrefix: parsed['api-user-agent-prefix'] ?? kDefaultApiUserAgentPrefix,
    appVersion: parsed['app-version'] ?? kDefaultAppVersion,
    buildNumber: parsed['build-number'] ?? kDefaultBuildNumber,
    mtlsSecret: parsed['mtls-secret'] ?? kDefaultMtlsSecret,
    generateWallet: false,
    publicAddress: wallet.publicAddress,
    privateKey: wallet.privateKey,
    firebaseToken: parsed['firebase-token'] ?? '',
    logger: (String message, [Map<String, dynamic>? details]) {
      logFn(message);
    },
  );
  logFn('registered: username=${regResult.username}');

  // 3. Build pipe config using obtained token and wallet address
  final authToken = MutableAuthToken(regResult.accessToken);
  final channelName = defaultChannelName(wallet.publicAddress);

  final pipeConfig = CommPipeConfig.fromParsed(
    <String, String>{...parsed, 'walletpub': wallet.publicAddress, 'auth-bearer-token': regResult.accessToken, 'channel': channelName},
    defaultDbPath: '.tool/comm_pipe_rx.sqlite',
    logTag: 'comm_rx',
  );

  final driver = CommRxDriver(
    config: pipeConfig,
    onEnvelope: (e) => printEnvelope('comm_rx', e),
    onLog: (message) => stdout.writeln('[comm_rx] $message'),
    authToken: authToken,
  );
  final connectionSubscription = driver.connectionStates.listen((state) {
    stdout.writeln('[comm_rx][connection] ${state.name}');
  });

  stdout.writeln('[comm_rx] starting with db=${pipeConfig.commConfig.dbPath} channel=$channelName');
  await driver.start();
  await driver.waitForConnection(timeout: Duration(seconds: pipeConfig.pusherConfig.waitTimeoutSeconds));
  stdout.writeln('[comm_rx] connected; listening for incoming events');

  await ProcessSignal.sigint.watch().first;
  stdout.writeln('\n[comm_rx] shutting down');
  await connectionSubscription.cancel();
  await driver.shutdown();
  driver.dispose();
}

void _printUsage() {
  stdout.writeln('''
comm_rx: register a wallet, obtain tokens, bootstrap CommPipe and print all incoming events.

Usage:
  dart run tools/comm_rx.dart [options]

Registration / API:
  --base-url=$kDefaultBaseUrl
  --firebase-token=
  --api-user-agent-prefix=$kDefaultApiUserAgentPrefix
  --app-version=$kDefaultAppVersion
  --build-number=$kDefaultBuildNumber
  --mtls-secret=<mtls secret>

Transport:
  --host=$kDefaultPusherHost
  --db-path=.tool/comm_pipe_rx.sqlite
  --outbound-endpoint=$kDefaultOutboundEndpoint
  --log-level=warning          (error|warning|info|debug)

Other:
  --help, -h
''');
}
