import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' as cp;
import 'package:comm_pipe/src/time/clock.dart';
import 'package:comm_pipe/src/time/impl/system_clock.dart';

import 'utils/comm_config.dart';
import 'utils/dev_defaults.dart';
import 'utils/device_routing.dart';
import 'utils/tool_event_types.dart';

class PipeBootstrap {
  final cp.CommPipe pipe;
  final cp.EventStoreSqlite store;

  /// Disposes transport-level resources (Pusher runtime lifecycle subscription,
  /// frames controller) that are not reachable through [cp.CommPipe.dispose].
  final Future<void> Function()? onDispose;

  /// Confirms the subscribed channel, not merely an open WebSocket. The pipe's
  /// recovery-oriented waiter can tolerate a connected socket after a timeout;
  /// live tools must not count fetch catch-up as a successful realtime setup.
  final Future<void> Function(Duration timeout)? waitForSubscription;

  const PipeBootstrap({required this.pipe, required this.store, this.onDispose, this.waitForSubscription});
}

class CommPipeConfig {
  final CommConfig commConfig;
  final CommonPusherCliConfig pusherConfig;
  final cp.LogLevel maxLogLevel;
  final String logTag;
  final Duration outboundTimeout;
  final bool suppressStoreDebugMessages;
  final bool deleteExistingDb;

  const CommPipeConfig({
    required this.commConfig,
    required this.pusherConfig,
    required this.maxLogLevel,
    required this.logTag,
    this.outboundTimeout = const Duration(seconds: 10),
    this.suppressStoreDebugMessages = true,
    this.deleteExistingDb = true,
  });

  factory CommPipeConfig.fromParsed(
    Map<String, String> parsed, {
    required String defaultDbPath,
    required String logTag,
    Duration outboundTimeout = const Duration(seconds: 10),
    bool suppressStoreDebugMessages = true,
  }) {
    final cp.LogLevel maxLogLevel = parseLogLevel(parsed['log-level']);
    final commConfig = CommConfig(
      common: CommonCommCliConfig.fromParsed(parsed),
      dbPath: parsed['db-path'] ?? defaultDbPath,
      outboundEndpoint: parsed['outbound-endpoint'] ?? kDefaultOutboundEndpoint,
    );
    final walletpub = commConfig.walletpub.isEmpty ? 'default' : commConfig.walletpub;
    final pusherConfig = CommonPusherCliConfig.fromParsed(parsed, defaultChannelName: defaultChannelName(walletpub));

    return CommPipeConfig(
      commConfig: commConfig,
      pusherConfig: pusherConfig,
      maxLogLevel: maxLogLevel,
      logTag: logTag,
      outboundTimeout: outboundTimeout,
      suppressStoreDebugMessages: suppressStoreDebugMessages,
    );
  }

  factory CommPipeConfig.fromArgs(
    List<String> args, {
    required String defaultDbPath,
    required String logTag,
    Duration outboundTimeout = const Duration(seconds: 10),
    bool suppressStoreDebugMessages = true,
  }) {
    return CommPipeConfig.fromParsed(
      parseArgs(args),
      defaultDbPath: defaultDbPath,
      logTag: logTag,
      outboundTimeout: outboundTimeout,
      suppressStoreDebugMessages: suppressStoreDebugMessages,
    );
  }
}

/// Mutable holder for the auth bearer token, allowing post-registration
/// updates to propagate to transports via closures.
class MutableAuthToken {
  String value;
  MutableAuthToken(this.value);
}

Future<PipeBootstrap> bootstrapPipe(CommPipeConfig config, {MutableAuthToken? authToken}) async {
  final commConfig = config.commConfig;
  final pusherConfig = config.pusherConfig;
  final Clock clock = SystemClock();

  String resolveToken() {
    if (authToken != null) return authToken.value;
    return commConfig.authBearerToken;
  }

  final inboundTransport = cp.PusherProtocolInboundTransport.fromPusherChannels(
    runtimeConfig: cp.PusherChannelsRuntimeConfig(
      scheme: pusherConfig.scheme,
      host: commConfig.host,
      port: pusherConfig.port,
      key: pusherConfig.key,
      channelName: pusherConfig.channelName,
      isPrivateChannel: pusherConfig.isPrivateChannel,
      authEndpoint: Uri.parse(pusherConfig.authEndpoint),
      authBearerTokenProvider: resolveToken,
      activityTimeout: Duration(milliseconds: pusherConfig.activityTimeoutMs),
      pongTimeout: Duration(milliseconds: pusherConfig.pongTimeoutMs),
      onLog: (level, message) {
        if (!level.satisfies(config.maxLogLevel)) return;
        stdout.writeln('[${config.logTag}][rx][${levelTag(level)}] $message');
      },
    ),
    config: cp.PusherInboundTransportConfig(registry: kToolEventTypeRegistry, senderAddrResolver: resolveToolSenderAddress),
  );
  final outboundTransport = cp.HttpBatchOutboundTransport(
    config: cp.HttpBatchOutboundTransportConfig(
      endpoint: Uri.parse(commConfig.outboundEndpoint),
      registry: kToolEventTypeRegistry,
      timeout: config.outboundTimeout,
      headersProvider: () {
        final String token = resolveToken();
        return <String, String>{if (token.isNotEmpty) 'authorization': 'Bearer $token'};
      },
      onLog: (level, message) {
        if (!level.satisfies(config.maxLogLevel)) return;
        stdout.writeln('[${config.logTag}][tx][${levelTag(level)}] $message');
      },
    ),
  );

  // PRD-87 recovery fetch-drain — mirror what the production app wires. Inbound
  // here is best-effort Pusher realtime; a frame the server ACCEPTED but never
  // pushed back (e.g. a `message_ack`) would otherwise leave the sender's
  // message stuck as `sent` forever. The periodic `GET /api/v3/events` catch-up
  // re-fetches it. Without this the live integration tests demand 100% realtime
  // delivery and flake on any drop (see tools/test/integration/IntegrationTestReadme.md).
  final eventsEndpoint = Uri.parse(commConfig.outboundEndpoint.replaceFirst(RegExp(r'/batch/?$'), '/events'));
  final fetchTransport = cp.HttpFetchInboundTransport(
    config: cp.HttpFetchInboundTransportConfig(
      endpoint: eventsEndpoint,
      timeout: config.outboundTimeout,
      senderAddrResolver: resolveToolSenderAddress,
      headersProvider: () {
        final String token = resolveToken();
        return <String, String>{if (token.isNotEmpty) 'authorization': 'Bearer $token'};
      },
      onLog: (level, message) {
        if (!level.satisfies(config.maxLogLevel)) return;
        stdout.writeln('[${config.logTag}][fetch][${levelTag(level)}] $message');
      },
    ),
  );

  if (config.deleteExistingDb) {
    final dbFile = File(commConfig.dbPath);
    if (await dbFile.exists()) {
      await dbFile.delete();
      if (cp.LogLevel.info.satisfies(config.maxLogLevel)) {
        stdout.writeln('[${config.logTag}] deleted existing db at ${commConfig.dbPath}');
      }
    }
  }

  final store = await cp.EventStoreSqlite.open(
    dbPath: commConfig.dbPath,
    clock: clock,
    registry: kToolEventTypeRegistry,
    onLog: (level, message) {
      if (!level.satisfies(config.maxLogLevel)) return;
      if (config.suppressStoreDebugMessages && _isSuppressedStoreDebugMessage(level, message)) {
        return;
      }
      stdout.writeln('[${config.logTag}][store][${levelTag(level)}] $message');
    },
  );

  final pipe = cp.CommPipe(
    config: cp.CommPipeConfig(
      inboundOnLog: (level, message) {
        if (!level.satisfies(config.maxLogLevel)) return;
        stdout.writeln('[${config.logTag}][inbound][${levelTag(level)}] $message');
      },
      outboundOnLog: (level, message) {
        if (!level.satisfies(config.maxLogLevel)) return;
        stdout.writeln('[${config.logTag}][outbound][${levelTag(level)}] $message');
      },
    ),
    store: store,
    transports: cp.TransportBundle(inbound: inboundTransport, outbound: outboundTransport, fetch: fetchTransport),
    registry: kToolEventTypeRegistry,
  );

  return PipeBootstrap(
    pipe: pipe,
    store: store,
    waitForSubscription: (timeout) => inboundTransport.waitForConnection(timeout: timeout),
    onDispose: () async {
      await inboundTransport.dispose();
      await fetchTransport.dispose();
    },
  );
}

bool _isSuppressedStoreDebugMessage(cp.LogLevel level, String message) {
  if (level != cp.LogLevel.debug) return false;
  return message == 'dequeueReady returning 0 outbound event(s)' || message == 'getPendingInbound returning 0 event(s)';
}
