#!/usr/bin/env dart

import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:signal_secure_messenger/signal_secure_messenger.dart';

import 'utils/sec_bootstrap.dart';
import 'utils/sec_config.dart';
import 'utils/tool_event_types.dart';

/// Max outbound messages in sender (burst) mode.
const int kSecureCommBurstMaxMessages = 10;

/// Pause between burst messages (after the first).
const Duration kSecureCommBurstInterval = Duration(seconds: 5);

/// Auto-reply body in receive-only mode.
const String kSecureCommAutoReplyText = 'Hello test';

/// Builds a copy-pasteable `./secure-comm-lite` invocation that targets the same
/// account/databases this `secure_comm` run just bootstrapped. The per-event
/// `--event-uuid` is intentionally omitted — pick it from the [rx] log line of
/// the message you want the lite messenger to decode.
String _buildSecureCommLiteCmd({required SecSendConfig config, required SecSendSession session}) {
  final String signalKeysDb = File(config.keyDbPath).absolute.path;
  final String commPipeEventsDb = File(config.dbPath).absolute.path;
  final String eventsEndpoint = '${config.baseUrl.replaceAll(RegExp(r'/+$'), '')}/v3/events';

  return <String>[
    './secure-comm-lite',
    '--signal-keys-db=$signalKeysDb',
    '--comm-pipe-events-db=$commPipeEventsDb',
    '--access-token=${session.accessToken}',
    '--wallet-registration-id=${session.publicAddress}',
    '--events-endpoint=$eventsEndpoint',
    '--verbose',
  ].join(' ');
}

Future<void> _sendAutoReply(SecureMessenger messenger, String sender) async {
  final Map<String, SendTicket> tickets = await messenger.send(
    type: ToolEventTypes.directMessage,
    payload: <String, dynamic>{'message': kSecureCommAutoReplyText},
    recipients: <String>[sender],
  );
  for (final MapEntry<String, SendTicket> entry in tickets.entries) {
    stdoutWritelnLong(
      '[secure_comm][tx][auto-reply] recipient=${entry.key} '
      'eventId=${entry.value.eventId} status=${entry.value.currentStatus.name}',
    );
  }
  await messenger.flush();
}

/// Numbered burst: `"<base> 1"` … `"<base> N"`; stops early when [shutdown] completes (Ctrl-C).
Future<void> _runBurstSend({required SecureMessenger messenger, required SecSendConfig config, required Completer<void> shutdown}) async {
  final String base = config.message.trim().isEmpty ? 'hello' : config.message.trim();

  for (int i = 1; i <= kSecureCommBurstMaxMessages; i++) {
    if (shutdown.isCompleted) {
      return;
    }
    if (i > 1) {
      await Future.any<void>(<Future<void>>[shutdown.future, Future<void>.delayed(kSecureCommBurstInterval)]);
      if (shutdown.isCompleted) {
        return;
      }
    }

    final String text = '$base $i';
    stdoutWritelnLong('[secure_comm] burst send $i/$kSecureCommBurstMaxMessages to ${config.address}...');
    final Map<String, SendTicket> tickets = await messenger.send(
      type: ToolEventTypes.directMessage,
      payload: <String, dynamic>{'message': text},
      recipients: <String>[config.address],
    );

    for (final MapEntry<String, SendTicket> entry in tickets.entries) {
      stdoutWritelnLong(
        '[secure_comm] send result: recipient=${entry.key} '
        'eventId=${entry.value.eventId} status=${entry.value.currentStatus.name}',
      );
    }

    await messenger.flush();
  }
}

void main(List<String> args) async {
  if (hasHelpFlag(args)) {
    printUsage();
    return;
  }

  final SecSendConfig config;
  try {
    config = SecSendConfig.fromArgs(args);
  } catch (error) {
    stderr.writeln('[secure_comm] $error');
    printUsage();
    exitCode = 64;
    return;
  }

  final SecSendSession session;
  try {
    session = await SecSendBootstrap(config: config, log: (String message) => stdoutWritelnLong('[secure_comm] $message')).run();
  } catch (error) {
    stderr.writeln('[secure_comm] bootstrap failed: $error');
    exitCode = 1;
    return;
  }

  stdoutWritelnLong('[secure_comm] secure-comm-lite cmd: ${_buildSecureCommLiteCmd(config: config, session: session)}');

  final SecureMessenger messenger = session.messenger;
  StreamSubscription<CommPipeConnectionState>? connectionSubscription;
  StreamSubscription<Envelope>? inboundSubscription;
  StreamSubscription<ProcessSignal>? sigintSubscription;
  final Completer<void> shutdown = Completer<void>();
  Future<void>? burstFuture;
  Future<void> pendingAutoReplies = Future<void>.value();

  try {
    connectionSubscription = messenger.onConnectionState().listen((CommPipeConnectionState state) {
      stdoutWritelnLong('[secure_comm][connection] ${state.name}');
    });

    stdoutWritelnLong('[secure_comm] starting transports...');
    await messenger.start();
    await messenger.waitForConnection(timeout: Duration(seconds: config.waitTimeoutSeconds));
    stdoutWritelnLong('[secure_comm] connected; channel=${config.resolveChannelName(session.publicAddress)}');

    sigintSubscription = ProcessSignal.sigint.watch().listen((_) {
      if (!shutdown.isCompleted) {
        shutdown.complete();
      }
    });

    final bool receiveOnly = config.address.isEmpty;

    inboundSubscription = messenger.on(EventChannel.message).listen((Envelope envelope) {
      if (envelope.type == EventType.commPipeAck) {
        return;
      }
      final String payloadJson = jsonEncode(envelope.payload);
      stdoutWritelnLong(
        '[secure_comm][rx] id=${envelope.id} type=${envelope.type.wireValue} '
        'payload=$payloadJson',
      );

      if (!receiveOnly) {
        return;
      }
      if (envelope.type != ToolEventTypes.directMessage && envelope.type != ToolEventTypes.userMessage) {
        return;
      }
      final String? sender = envelope.sender;
      if (sender == null || sender.isEmpty) {
        stderr.writeln(
          '[secure_comm][tx][auto-reply] skipped: missing sender on envelope '
          '${envelope.id}',
        );
        return;
      }

      pendingAutoReplies = pendingAutoReplies.then((_) async {
        try {
          await _sendAutoReply(messenger, sender);
        } catch (error, stackTrace) {
          stderr.writeln('[secure_comm][tx][auto-reply] failed for sender=$sender error=$error');
          stderr.writeln('$stackTrace');
        }
      });
    });

    if (config.address.isNotEmpty) {
      stdoutWritelnLong(
        '[secure_comm] sender mode: up to $kSecureCommBurstMaxMessages messages '
        'every ${kSecureCommBurstInterval.inSeconds}s to ${config.address}',
      );
      burstFuture = _runBurstSend(messenger: messenger, config: config, shutdown: shutdown);
    } else {
      stdoutWritelnLong(
        '[secure_comm] receive-only mode; auto-reply "$kSecureCommAutoReplyText" '
        'after each direct/user message',
      );
    }

    stdoutWritelnLong('[secure_comm] listening for incoming messages (Ctrl-C to quit)');
    await shutdown.future;
    stdoutWritelnLong('\n[secure_comm] shutting down...');
  } catch (error) {
    stderr.writeln('[secure_comm] error: $error');
    exitCode = 1;
  } finally {
    await pendingAutoReplies;
    await inboundSubscription?.cancel();
    await connectionSubscription?.cancel();
    await sigintSubscription?.cancel();
    await messenger.shutdown();
    messenger.dispose();
    if (burstFuture != null) {
      await burstFuture;
    }
    await session.onDispose();
    stdoutWritelnLong('[secure_comm] done');
  }
}
