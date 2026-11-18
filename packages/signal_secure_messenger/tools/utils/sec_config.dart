import 'dart:io';
import 'dart:math';

import 'package:pipe_log/pipe_log.dart';

// ── Dev defaults (mirrored from comm_pipe/tools/utils/dev_defaults.dart) ──

const String kDefaultBaseUrl = 'http://127.0.0.1:8080/api';
const String kDefaultOutboundEndpoint = 'http://127.0.0.1:8080/api/v3/batch';
const String kDefaultPusherHost = '127.0.0.1';
const String kDefaultPusherScheme = 'ws';
const int kDefaultPusherPort = 8080;
const String kDefaultPusherKey = '';
const String kDefaultPusherAuthEndpoint = 'http://127.0.0.1:8080/api/v3/pusher-auth';
const String kDefaultApiUserAgentPrefix = 'arx-messaging-sdk';
const String kDefaultAppVersion = '0.0.0';
const String kDefaultBuildNumber = '0';
const String kDefaultMtlsSecret = '';
const int kDefaultActivityTimeoutMs = 10000;
const int kDefaultPongTimeoutMs = 5000;

const String kPrivateMessagesChannelPrefix = 'private-messages';

// ── Minimal CLI arg parsing (mirrored from comm_pipe/tools/utils/comm_config.dart) ──

Map<String, String> parseArgs(List<String> args) {
  final Map<String, String> values = <String, String>{};
  for (int i = 0; i < args.length; i++) {
    final String arg = args[i];
    if (!arg.startsWith('--')) continue;
    final List<String> keyValue = arg.substring(2).split('=');
    if (keyValue.length > 1) {
      values[keyValue.first] = keyValue.sublist(1).join('=');
      continue;
    }
    final String key = keyValue.first;
    final bool hasValue = i + 1 < args.length && !args[i + 1].startsWith('--');
    if (hasValue) {
      values[key] = args[i + 1];
      i++;
    } else {
      values[key] = 'true';
    }
  }
  return values;
}

bool hasHelpFlag(List<String> args) {
  return args.contains('--help') || args.contains('-h');
}

String _shortId() {
  final Random r = Random.secure();
  return List<String>.generate(8, (_) => r.nextInt(16).toRadixString(16)).join();
}

String defaultChannelName(String walletpub) {
  return '$kPrivateMessagesChannelPrefix.$walletpub';
}

// ── SecSendConfig ──────────────────────────────────────────────────

class SecSendConfig {
  final String address;
  final String message;
  final String baseUrl;
  final String firebaseToken;

  final String host;
  final String scheme;
  final int port;
  final String pusherKey;
  final String channelName;
  final String authEndpoint;
  final String outboundEndpoint;
  final int activityTimeoutMs;
  final int pongTimeoutMs;
  final int waitTimeoutSeconds;

  final String apiUserAgentPrefix;
  final String appVersion;
  final String buildNumber;
  final String mtlsSecret;

  final LogLevel maxLogLevel;

  final String dbPath;
  final String keyDbPath;

  const SecSendConfig({
    required this.address,
    required this.message,
    required this.baseUrl,
    required this.firebaseToken,
    required this.host,
    required this.scheme,
    required this.port,
    required this.pusherKey,
    required this.channelName,
    required this.authEndpoint,
    required this.outboundEndpoint,
    required this.activityTimeoutMs,
    required this.pongTimeoutMs,
    required this.waitTimeoutSeconds,
    required this.apiUserAgentPrefix,
    required this.appVersion,
    required this.buildNumber,
    required this.mtlsSecret,
    required this.maxLogLevel,
    required this.dbPath,
    required this.keyDbPath,
  });

  factory SecSendConfig.fromParsed(Map<String, String> parsed) {
    final String address = parsed['address'] ?? '';
    final String message = parsed['message'] ?? 'hello';

    final bool verbose = parsed.containsKey('verbose');
    final LogLevel logLevel = verbose ? LogLevel.debug : LogLevel.warn;

    return SecSendConfig(
      address: address,
      message: message,
      baseUrl: parsed['base-url'] ?? kDefaultBaseUrl,
      firebaseToken: parsed['firebase-token'] ?? '',
      host: parsed['host'] ?? kDefaultPusherHost,
      scheme: parsed['scheme'] ?? kDefaultPusherScheme,
      port: int.tryParse(parsed['port'] ?? '') ?? kDefaultPusherPort,
      pusherKey: parsed['key'] ?? kDefaultPusherKey,
      channelName: parsed['channel'] ?? '',
      authEndpoint: parsed['auth-endpoint'] ?? kDefaultPusherAuthEndpoint,
      outboundEndpoint: parsed['outbound-endpoint'] ?? kDefaultOutboundEndpoint,
      activityTimeoutMs: int.tryParse(parsed['activity-timeout-ms'] ?? '') ?? kDefaultActivityTimeoutMs,
      pongTimeoutMs: int.tryParse(parsed['pong-timeout-ms'] ?? '') ?? kDefaultPongTimeoutMs,
      waitTimeoutSeconds: int.tryParse(parsed['wait-timeout-seconds'] ?? '') ?? 10,
      apiUserAgentPrefix: parsed['api-user-agent-prefix'] ?? kDefaultApiUserAgentPrefix,
      appVersion: parsed['app-version'] ?? kDefaultAppVersion,
      buildNumber: parsed['build-number'] ?? kDefaultBuildNumber,
      mtlsSecret: parsed['mtls-secret'] ?? kDefaultMtlsSecret,
      maxLogLevel: logLevel,
      dbPath: parsed['db-path'] ?? '.tool/secure_comm_${_shortId()}.sqlite',
      keyDbPath: parsed['key-db-path'] ?? '.tool/secure_comm_keys_${_shortId()}.sqlite',
    );
  }

  factory SecSendConfig.fromArgs(List<String> args) {
    return SecSendConfig.fromParsed(parseArgs(args));
  }

  String resolveChannelName(String walletPub) {
    if (channelName.isNotEmpty) return channelName;
    return defaultChannelName(walletPub);
  }
}

void printUsage() {
  stdout.writeln('''
secure_comm — register a new user, send encrypted messages, listen for events.

Usage:
  dart run tools/secure_comm.dart [options]

Modes:
  Receive-only (omit --address):
    After each incoming direct/user message, sends auto-reply "Hello test" to the sender.

  Sender (--address set):
    Sends up to 10 numbered messages every 5 seconds: "<message> 1", "<message> 2", …
    (first message is sent immediately; then 5 s pause between the rest.)

Optional:
  --address=<recipient wallet public address>  (if omitted, receive-only mode)
  --message=hello   (base text for numbered burst in sender mode; default hello)

Registration / API:
  --base-url=$kDefaultBaseUrl
  --firebase-token=

Transport:
  --host=$kDefaultPusherHost
  --scheme=$kDefaultPusherScheme
  --port=$kDefaultPusherPort
  --key=<pusher-key>
  --channel=<override channel name>
  --auth-endpoint=$kDefaultPusherAuthEndpoint
  --outbound-endpoint=$kDefaultOutboundEndpoint
  --activity-timeout-ms=$kDefaultActivityTimeoutMs
  --pong-timeout-ms=$kDefaultPongTimeoutMs
  --wait-timeout-seconds=10
  --db-path=.tool/secure_comm_<uuid>.sqlite  (auto-generated if omitted)

Logging:
  --verbose                     (debug-level logging; defaults to warning)

Other:
  --help, -h
''');
}
