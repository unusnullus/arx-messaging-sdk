#!/usr/bin/env dart

import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' hide CommPipeConfig;

import 'drivers/comm_tx_driver.dart';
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
  void logFn(String message) => stdout.writeln('[comm_tx] $message');

  final CommTxConfig txConfig;
  try {
    txConfig = CommTxConfig.fromParsed(parsed);
  } catch (error) {
    stderr.writeln('[comm_tx] $error');
    _printUsage();
    exitCode = 64;
    return;
  }

  final List<CommTxSendRequest> requestsFromFile;
  try {
    requestsFromFile = await CommTxDriver.loadRequestsFromJsonFile(txConfig.filePath);
  } catch (error) {
    stderr.writeln('[comm_tx] invalid input file: $error');
    _printUsage();
    exitCode = 64;
    return;
  }

  // 1. Wallet
  logFn('generating wallet...');
  const WalletRegistrationUtil walletUtil = WalletRegistrationUtil();
  final WalletIdentity wallet = await walletUtil.resolveWallet(generateWallet: true);
  logFn('wallet=${wallet.publicAddress}');

  // 2. Register with server to obtain access token
  final String baseUrl = parsed['base-url'] ?? kDefaultBaseUrl;
  final String? refusal = productionRegistrationRefusal(baseUrl);
  if (refusal != null) {
    stderr.writeln('[comm_tx] $refusal');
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
    defaultDbPath: '.tool/comm_pipe_tx.sqlite',
    logTag: 'comm_tx',
  );

  final driver = CommTxDriver(config: pipeConfig, onLog: (message) => stdout.writeln('[comm_tx] $message'), authToken: authToken);
  final connectionSubscription = driver.connectionStates.listen((state) {
    stdout.writeln('[comm_tx][connection] ${state.name}');
  });

  try {
    stdout.writeln('[comm_tx] starting with db=${pipeConfig.commConfig.dbPath} channel=$channelName');
    await driver.start();
    final requests = requestsFromFile
        .map((request) => CommTxSendRequest(type: request.type, payload: request.payload, recipients: <String>[txConfig.recipientId]))
        .toList();
    stdout.writeln('[comm_tx] connected; sending ${requests.length} message(s) from ${txConfig.filePath}');
    stdout.writeln('[comm_tx] recipient=${txConfig.recipientId}');
    if (txConfig.loop) {
      stdout.writeln('[comm_tx] loop=on delay=${txConfig.loopDelaySeconds}s (Ctrl+C to stop)');
    }

    var iteration = 0;
    while (true) {
      iteration++;
      if (txConfig.loop) {
        stdout.writeln('[comm_tx] iteration #$iteration: sending ${requests.length} message(s)');
      }
      final runResult = await driver.sendAndWait(
        requests: requests,
        ackTimeout: Duration(seconds: txConfig.ackTimeoutSeconds),
      );
      final failures = runResult.messages.where((result) => !result.success);
      if (failures.isNotEmpty) {
        for (final failure in failures) {
          stderr.writeln('[comm_tx][ack][failed] eventId=${failure.eventId} reason=${failure.failureReason ?? 'unknown'}');
        }
        stderr.writeln('[comm_tx] failed: ${failures.length}/${runResult.messages.length} message(s) not delivered');
        exitCode = 1;
        return;
      }

      stdout.writeln('[comm_tx] success: all ${runResult.messages.length} message(s) delivered');

      if (!txConfig.loop) break;
      stdout.writeln('[comm_tx] sleeping ${txConfig.loopDelaySeconds}s before next iteration...');
      await Future<void>.delayed(Duration(seconds: txConfig.loopDelaySeconds));
    }
  } catch (error) {
    stderr.writeln('[comm_tx] failed: $error');
    exitCode = 1;
  } finally {
    await connectionSubscription.cancel();
    await driver.shutdown();
    driver.dispose();
  }
}

class CommTxConfig {
  final String filePath;
  final String recipientId;
  final int ackTimeoutSeconds;
  final bool loop;
  final int loopDelaySeconds;

  const CommTxConfig({
    required this.filePath,
    required this.recipientId,
    required this.ackTimeoutSeconds,
    required this.loop,
    required this.loopDelaySeconds,
  });

  static const String defaultFilePath = 'sample_messages.json';
  static const int defaultAckTimeoutSeconds = 60;
  static const int defaultLoopDelaySeconds = 0;

  factory CommTxConfig.fromParsed(Map<String, String> parsed) {
    final filePath = (parsed['file'] ?? '').isEmpty ? defaultFilePath : parsed['file']!;
    final recipientId = parsed['recipient-id'] ?? '';
    final ackTimeoutRaw = parsed['ack-timeout-seconds'] ?? '';
    final ackTimeoutSeconds = int.tryParse(ackTimeoutRaw) ?? defaultAckTimeoutSeconds;
    final loop = (parsed['loop'] ?? 'true').toLowerCase() != 'false';
    final loopDelaySeconds = int.tryParse(parsed['loop-delay-seconds'] ?? '') ?? defaultLoopDelaySeconds;

    if (recipientId.trim().isEmpty) {
      throw ArgumentError('missing required --recipient-id');
    }
    if (ackTimeoutSeconds <= 0) {
      throw ArgumentError('invalid --ack-timeout-seconds (must be > 0)');
    }
    if (loopDelaySeconds < 0) {
      throw ArgumentError('invalid --loop-delay-seconds (must be >= 0)');
    }

    return CommTxConfig(
      filePath: filePath,
      recipientId: recipientId.trim(),
      ackTimeoutSeconds: ackTimeoutSeconds,
      loop: loop,
      loopDelaySeconds: loopDelaySeconds,
    );
  }
}

void _printUsage() {
  stdout.writeln('''
comm_tx: register a wallet, obtain tokens, send application messages from a JSON file and wait for delivery acks.

Usage:
  dart run tools/comm_tx.dart --recipient-id=<walletpub> [options]

Required:
  --recipient-id=<recipient walletpub>

Optional:
  --file=<path-to-json-array>            (default: tools/sample_messages.json)
  --ack-timeout-seconds=<seconds>        (default: 60)
  --loop=<true|false>                    (default: true; resends continuously)
  --loop-delay-seconds=<seconds>         (default: 10)

Input JSON format:
  [
    {"type":"text_message","payload":{"message":"hello"}},
    {"type":"chat_typing","payload":{"isTyping":true}}
  ]

Registration / API:
  --base-url=$kDefaultBaseUrl
  --firebase-token=
  --api-user-agent-prefix=$kDefaultApiUserAgentPrefix
  --app-version=$kDefaultAppVersion
  --build-number=$kDefaultBuildNumber
  --mtls-secret=<mtls secret>

Transport:
  --host=$kDefaultPusherHost
  --db-path=.tool/comm_pipe_tx.sqlite
  --outbound-endpoint=$kDefaultOutboundEndpoint
  --log-level=warning          (error|warning|info|debug)

Pusher options:
  --scheme=$kDefaultPusherScheme
  --port=$kDefaultPusherPort
  --key=$kDefaultPusherKey
  --channel=private-messages.<walletpub>
  --private=true
  --auth-endpoint=$kDefaultPusherAuthEndpoint
  --activity-timeout-ms=$kDefaultActivityTimeoutMs
  --pong-timeout-ms=$kDefaultPongTimeoutMs
  --wait-timeout-seconds=10

Other:
  --help, -h
''');
}
