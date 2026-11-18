import 'dart:io';

import 'package:pipe_log/pipe_log.dart';

import '../../utils/sec_config.dart';

/// Live integration settings for [signal_secure_messenger], aligned with
/// [comm_pipe] `tools/test/config/live_integration_config.dart`.
///
/// Enable with **`SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION=1`** or the same
/// **`COMM_PIPE_RUN_LIVE_INTEGRATION=1`** used for comm_pipe live tests.
///
/// Optional: **`SIGNAL_SECURE_MESSENGER_LIVE_VERBOSE=1`** or
/// **`COMM_PIPE_LIVE_VERBOSE=1`** (set to `0` to silence).
class LiveIntegrationConfig {
  final bool enabled;
  final bool verboseLogs;
  final String baseUrl;
  final String outboundEndpoint;
  final String pusherHost;
  final String pusherScheme;
  final int pusherPort;
  final String pusherKey;
  final String pusherAuthEndpoint;
  final String apiUserAgentPrefix;
  final String appVersion;
  final String buildNumber;
  final String mtlsSecret;
  final int activityTimeoutMs;
  final int pongTimeoutMs;
  final int connectionTimeoutSeconds;
  final int ackTimeoutSeconds;
  final int receiveTimeoutSeconds;

  const LiveIntegrationConfig({
    required this.enabled,
    required this.verboseLogs,
    required this.baseUrl,
    required this.outboundEndpoint,
    required this.pusherHost,
    required this.pusherScheme,
    required this.pusherPort,
    required this.pusherKey,
    required this.pusherAuthEndpoint,
    required this.apiUserAgentPrefix,
    required this.appVersion,
    required this.buildNumber,
    required this.mtlsSecret,
    required this.activityTimeoutMs,
    required this.pongTimeoutMs,
    required this.connectionTimeoutSeconds,
    required this.ackTimeoutSeconds,
    required this.receiveTimeoutSeconds,
  });

  /// Passed to `test(..., skip: ...)` when live integration is disabled.
  String? get skipUnlessEnabled => enabled
      ? null
      : 'Set SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION=1 '
            '(or COMM_PIPE_RUN_LIVE_INTEGRATION=1) to enable live integration tests.';

  factory LiveIntegrationConfig.fromEnvironment() {
    final Map<String, String> env = Platform.environment;
    final bool messengerFlag = env['SIGNAL_SECURE_MESSENGER_RUN_LIVE_INTEGRATION'] == '1';
    final bool commPipeFlag = env['COMM_PIPE_RUN_LIVE_INTEGRATION'] == '1';

    // Same default as comm_pipe: verbose unless COMM_PIPE_LIVE_VERBOSE=0.
    final bool verboseLogs = env['COMM_PIPE_LIVE_VERBOSE'] != '0' || env['SIGNAL_SECURE_MESSENGER_LIVE_VERBOSE'] == '1';

    return LiveIntegrationConfig(
      enabled: messengerFlag || commPipeFlag,
      verboseLogs: verboseLogs,
      baseUrl: env['COMM_PIPE_BASE_URL'] ?? kDefaultBaseUrl,
      outboundEndpoint: env['COMM_PIPE_OUTBOUND_ENDPOINT'] ?? kDefaultOutboundEndpoint,
      pusherHost: env['COMM_PIPE_PUSHER_HOST'] ?? kDefaultPusherHost,
      pusherScheme: env['COMM_PIPE_PUSHER_SCHEME'] ?? kDefaultPusherScheme,
      pusherPort: int.tryParse(env['COMM_PIPE_PUSHER_PORT'] ?? '') ?? kDefaultPusherPort,
      pusherKey: env['COMM_PIPE_PUSHER_KEY'] ?? kDefaultPusherKey,
      pusherAuthEndpoint: env['COMM_PIPE_PUSHER_AUTH_ENDPOINT'] ?? kDefaultPusherAuthEndpoint,
      apiUserAgentPrefix: env['COMM_PIPE_API_USER_AGENT_PREFIX'] ?? kDefaultApiUserAgentPrefix,
      appVersion: env['COMM_PIPE_APP_VERSION'] ?? kDefaultAppVersion,
      buildNumber: env['COMM_PIPE_BUILD_NUMBER'] ?? kDefaultBuildNumber,
      mtlsSecret: env['COMM_PIPE_MTLS_SECRET'] ?? kDefaultMtlsSecret,
      activityTimeoutMs: int.tryParse(env['COMM_PIPE_ACTIVITY_TIMEOUT_MS'] ?? '') ?? kDefaultActivityTimeoutMs,
      pongTimeoutMs: int.tryParse(env['COMM_PIPE_PONG_TIMEOUT_MS'] ?? '') ?? kDefaultPongTimeoutMs,
      connectionTimeoutSeconds: int.tryParse(env['COMM_PIPE_CONNECTION_TIMEOUT_SECONDS'] ?? '') ?? 20,
      ackTimeoutSeconds: int.tryParse(env['COMM_PIPE_ACK_TIMEOUT_SECONDS'] ?? '') ?? 120,
      receiveTimeoutSeconds: int.tryParse(env['COMM_PIPE_RECEIVE_TIMEOUT_SECONDS'] ?? '') ?? 120,
    );
  }

  /// [SecSendConfig] for [SecSendBootstrap] (receive-only: no `--address` / message).
  SecSendConfig toSecSendConfig({required String dbPath, String? keyDbPath}) {
    final LogLevel logLevel = verboseLogs ? LogLevel.debug : LogLevel.warn;
    final String resolvedKeyDbPath = keyDbPath ?? dbPath.replaceAll('.sqlite', '_keys.sqlite');
    return SecSendConfig(
      address: '',
      message: '',
      baseUrl: baseUrl,
      firebaseToken: '',
      host: pusherHost,
      scheme: pusherScheme,
      port: pusherPort,
      pusherKey: pusherKey,
      channelName: '',
      authEndpoint: pusherAuthEndpoint,
      outboundEndpoint: outboundEndpoint,
      activityTimeoutMs: activityTimeoutMs,
      pongTimeoutMs: pongTimeoutMs,
      waitTimeoutSeconds: connectionTimeoutSeconds,
      apiUserAgentPrefix: apiUserAgentPrefix,
      appVersion: appVersion,
      buildNumber: buildNumber,
      mtlsSecret: mtlsSecret,
      maxLogLevel: logLevel,
      dbPath: dbPath,
      keyDbPath: resolvedKeyDbPath,
    );
  }
}
