import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' as cp;

import 'dev_defaults.dart';

const String privateMessagesChannelPrefix = 'private-messages';

class CommonCommCliConfig {
  final String host;
  final String walletpub;
  final String authBearerToken;

  const CommonCommCliConfig({required this.host, required this.walletpub, required this.authBearerToken});

  factory CommonCommCliConfig.fromParsed(Map<String, String> parsed) {
    return CommonCommCliConfig(
      host: parsed['host'] ?? kDefaultPusherHost,
      walletpub: parsed['walletpub'] ?? '',
      authBearerToken: parsed['auth-bearer-token'] ?? '',
    );
  }

  factory CommonCommCliConfig.fromArgs(List<String> args) {
    return CommonCommCliConfig.fromParsed(parseArgs(args));
  }
}

class CommonPusherCliConfig {
  final String scheme;
  final int port;
  final String key;
  final String channelName;
  final bool isPrivateChannel;
  final String authEndpoint;
  final int activityTimeoutMs;
  final int pongTimeoutMs;
  final int waitTimeoutSeconds;

  const CommonPusherCliConfig({
    required this.scheme,
    required this.port,
    required this.key,
    required this.channelName,
    required this.isPrivateChannel,
    required this.authEndpoint,
    required this.activityTimeoutMs,
    required this.pongTimeoutMs,
    required this.waitTimeoutSeconds,
  });

  factory CommonPusherCliConfig.fromParsed(Map<String, String> parsed, {required String defaultChannelName}) {
    return CommonPusherCliConfig(
      scheme: parsed['scheme'] ?? kDefaultPusherScheme,
      port: int.tryParse(parsed['port'] ?? '') ?? kDefaultPusherPort,
      key: parsed['key'] ?? kDefaultPusherKey,
      channelName: parsed['channel'] ?? defaultChannelName,
      isPrivateChannel: (parsed['private'] ?? 'true').toLowerCase() != 'false',
      authEndpoint: parsed['auth-endpoint'] ?? kDefaultPusherAuthEndpoint,
      activityTimeoutMs: int.tryParse(parsed['activity-timeout-ms'] ?? '') ?? kDefaultActivityTimeoutMs,
      pongTimeoutMs: int.tryParse(parsed['pong-timeout-ms'] ?? '') ?? kDefaultPongTimeoutMs,
      waitTimeoutSeconds: int.tryParse(parsed['wait-timeout-seconds'] ?? '') ?? 10,
    );
  }
}

class CommConfig {
  final CommonCommCliConfig common;
  final String dbPath;
  final String outboundEndpoint;

  const CommConfig({required this.common, required this.dbPath, required this.outboundEndpoint});

  String get host => common.host;
  String get walletpub => common.walletpub;
  String get authBearerToken => common.authBearerToken;

  factory CommConfig.fromArgs(List<String> args) {
    final parsed = parseArgs(args);
    return CommConfig(
      common: CommonCommCliConfig.fromParsed(parsed),
      dbPath: parsed['db-path'] ?? '.tool/comm_pipe_rx.sqlite',
      outboundEndpoint: parsed['outbound-endpoint'] ?? kDefaultOutboundEndpoint,
    );
  }
}

Map<String, String> parseArgs(List<String> args) {
  final values = <String, String>{};
  for (var i = 0; i < args.length; i++) {
    final arg = args[i];
    if (!arg.startsWith('--')) continue;
    final keyValue = arg.substring(2).split('=');
    if (keyValue.length > 1) {
      values[keyValue.first] = keyValue.sublist(1).join('=');
      continue;
    }

    final key = keyValue.first;
    final hasValue = i + 1 < args.length && !args[i + 1].startsWith('--');
    if (hasValue) {
      values[key] = args[i + 1];
      i++;
    } else {
      values[key] = 'true';
    }
  }
  return values;
}

List<String> parsePositionalArgs(List<String> args) {
  final values = <String>[];
  for (var i = 0; i < args.length; i++) {
    final arg = args[i];
    if (!arg.startsWith('--')) {
      values.add(arg);
      continue;
    }
    if (arg.contains('=')) {
      continue;
    }
    if (i + 1 < args.length && !args[i + 1].startsWith('--')) {
      i++;
    }
  }
  return values;
}

bool hasHelpFlag(List<String> args) {
  return args.contains('--help') || args.contains('-h');
}

String defaultChannelName(String walletpub) {
  return '$privateMessagesChannelPrefix.$walletpub';
}

String levelTag(cp.LogLevel level) {
  return level.name;
}

cp.LogLevel parseLogLevel(String? rawValue) {
  final String value = (rawValue ?? 'warn').trim().toLowerCase();
  return switch (value) {
    'error' => cp.LogLevel.error,
    'warning' || 'warn' => cp.LogLevel.warn,
    'info' => cp.LogLevel.info,
    'debug' => cp.LogLevel.debug,
    _ => cp.LogLevel.warn,
  };
}

void printEnvelope(String tag, cp.Envelope envelope) {
  if (envelope.type == cp.EventType.commPipeAck) return;
  final String payloadJson = jsonEncode(envelope.payload);
  stdout.writeln('[$tag][rx] id=${envelope.id} type=${envelope.type.wireValue} payload=$payloadJson');
}
