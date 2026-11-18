#!/usr/bin/env dart

import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';

import 'utils/comm_config.dart';
import 'utils/dev_defaults.dart';
import 'utils/tool_event_types.dart';

void main(List<String> args) async {
  final config = RawTxConfig.fromArgs(args);
  if (config.showHelp) {
    _printUsage();
    return;
  }

  if (config.message.isEmpty) {
    stderr.writeln('[raw_tx] missing message argument');
    _printUsage();
    exitCode = 64;
    return;
  }

  if (config.address.isEmpty) {
    stderr.writeln('[raw_tx] missing required --address');
    _printUsage();
    exitCode = 64;
    return;
  }

  final transport = HttpBatchOutboundTransport(
    config: HttpBatchOutboundTransportConfig(
      endpoint: Uri.parse(config.endpoint),
      registry: kToolEventTypeRegistry,
      timeout: Duration(seconds: config.timeoutSeconds),
      headersProvider: () => <String, String>{if (config.authBearerToken.isNotEmpty) 'authorization': 'Bearer ${config.authBearerToken}'},
      onLog: (level, message) {
        if (!_shouldLogFull(level)) return;
        stdout.writeln('[raw_tx][${_levelTag(level)}] $message');
      },
    ),
  );

  final now = DateTime.now().millisecondsSinceEpoch;
  final wrappedPayload = <String, dynamic>{'kind': 'raw', 'name': 'custom', 'data': config.message};
  final event = OutboundEnvelope(
    eventId: '${now}_${config.address}',
    type: config.type,
    recipientAddr: config.address,
    encodedPayload: jsonEncode(wrappedPayload),
    timestamp: now,
  );

  stdout.writeln('[raw_tx] endpoint=${config.endpoint}');
  stdout.writeln('[raw_tx] type=${config.type} address=${config.address}');
  stdout.writeln('[raw_tx] timeoutSeconds=${config.timeoutSeconds}');
  stdout.writeln('[raw_tx] authTokenSet=${config.authBearerToken.isNotEmpty}');
  stdout.writeln('[raw_tx] sending: ${config.message}');

  final result = await transport.sendBatch(<OutboundEnvelope>[event]);
  stdout.writeln(
    jsonEncode(<String, dynamic>{
      'success': result.success,
      'serverTimestamp': result.serverTimestamp,
      'error': result.error,
      'recipientResults': result.recipientResults
          .map((r) => <String, dynamic>{'recipientAddr': r.recipientAddr, 'isOnline': r.isOnline})
          .toList(),
    }),
  );

  if (!result.success) {
    exitCode = 1;
  }
}

class RawTxConfig {
  final String endpoint;
  final String authBearerToken;
  final String address;
  final String message;
  final String sender;
  final String type;
  final int timeoutSeconds;
  final bool showHelp;

  const RawTxConfig({
    required this.endpoint,
    required this.authBearerToken,
    required this.address,
    required this.message,
    required this.sender,
    required this.type,
    required this.timeoutSeconds,
    required this.showHelp,
  });

  factory RawTxConfig.fromArgs(List<String> args) {
    final parsed = parseArgs(args);
    final positional = parsePositionalArgs(args);
    final commonConfig = CommonCommCliConfig.fromParsed(parsed);
    final showHelp = parsed.containsKey('help') || parsed.containsKey('h');

    return RawTxConfig(
      endpoint: parsed['endpoint'] ?? kDefaultOutboundEndpoint,
      authBearerToken: commonConfig.authBearerToken,
      address: parsed['address'] ?? '',
      message: parsed['message'] ?? (positional.isNotEmpty ? positional.first : ''),
      sender: parsed['sender'] ?? '',
      type: parsed['type'] ?? 'text_message',
      timeoutSeconds: int.tryParse(parsed['timeout-seconds'] ?? '') ?? 10,
      showHelp: showHelp,
    );
  }
}

void _printUsage() {
  stdout.writeln('''
raw_tx: send one outbound message to a provided address.

Usage:
  dart run tools/raw_tx.dart "<message>" --address=<recipientAddr> [options]

Required:
  --address=<recipientAddr>

Options (defaults):
  --endpoint=$kDefaultOutboundEndpoint
  --auth-bearer-token=
  --type=text_message
  --sender=
  --timeout-seconds=10
  --help

Examples:
  dart run tools/raw_tx.dart "hello from cli" --address=abc123 --auth-bearer-token=<jwt>
  dart run tools/raw_tx.dart --message="hello" --address=abc123 --type=chat_typing
''');
}

String _levelTag(LogLevel level) {
  return level.name;
}

bool _shouldLogFull(LogLevel level) {
  return switch (level) {
    LogLevel.info || LogLevel.warn || LogLevel.error || LogLevel.fault => true,
    LogLevel.debug => true,
  };
}
