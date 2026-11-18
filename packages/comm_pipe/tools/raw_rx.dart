#!/usr/bin/env dart

import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:dart_pusher_channels/dart_pusher_channels.dart';

import 'utils/comm_config.dart';
import 'utils/dev_defaults.dart';
import 'utils/tool_event_types.dart';

void main(List<String> args) async {
  final config = RawRxConfig.fromArgs(args);
  if (config.showHelp) {
    _printUsage();
    return;
  }

  final runner = _RawRxRunner(config);
  final transport = PusherProtocolInboundTransport(
    runtime: runner.runtime,
    config: PusherInboundTransportConfig(registry: kToolEventTypeRegistry),
  );

  final sub = transport.events.listen((event) {
    stdout.writeln(
      jsonEncode(<String, dynamic>{
        'kind': 'mapped',
        'id': event.id,
        'name': event.name,
        'senderAddr': event.senderAddr,
        'timestamp': event.timestamp,
        'isBusy': event.isBusy,
        'data': event.data,
      }),
    );
  });

  stdout.writeln('[raw_rx] connecting to ${config.scheme}://${config.host}:${config.port}');
  stdout.writeln('[raw_rx] channel=${config.channelName} private=${config.isPrivateChannel}');
  if (config.walletpub.isNotEmpty) {
    stdout.writeln('[raw_rx] walletpub=${config.walletpub}');
  }
  await transport.waitForConnection(timeout: Duration(seconds: config.waitTimeoutSeconds));
  stdout.writeln('[raw_rx] connected and subscribed; waiting for events (Ctrl+C to stop)');

  await ProcessSignal.sigint.watch().first;
  stdout.writeln('\n[raw_rx] shutting down');

  await sub.cancel();
  await transport.dispose();
  await runner.dispose();
}

class RawRxConfig {
  static const String defaultChannelPrefix = 'private-messages';

  final String scheme;
  final String host;
  final int port;
  final String key;
  final String channelName;
  final bool isPrivateChannel;
  final String authEndpoint;
  final String authBearerToken;
  final String walletpub;
  final int activityTimeoutMs;
  final int pongTimeoutMs;
  final int waitTimeoutSeconds;
  final bool showHelp;

  const RawRxConfig({
    required this.scheme,
    required this.host,
    required this.port,
    required this.key,
    required this.channelName,
    required this.isPrivateChannel,
    required this.authEndpoint,
    required this.authBearerToken,
    required this.walletpub,
    required this.activityTimeoutMs,
    required this.pongTimeoutMs,
    required this.waitTimeoutSeconds,
    required this.showHelp,
  });

  factory RawRxConfig.fromArgs(List<String> args) {
    final parsed = parseArgs(args);
    final commonConfig = CommonCommCliConfig.fromParsed(parsed);
    final showHelp = parsed.containsKey('help') || parsed.containsKey('h');
    final walletpub = commonConfig.walletpub.isEmpty ? 'default' : commonConfig.walletpub;
    final pusherConfig = CommonPusherCliConfig.fromParsed(parsed, defaultChannelName: '$defaultChannelPrefix.$walletpub');

    return RawRxConfig(
      scheme: pusherConfig.scheme,
      host: commonConfig.host,
      port: pusherConfig.port,
      key: pusherConfig.key,
      channelName: pusherConfig.channelName,
      isPrivateChannel: pusherConfig.isPrivateChannel,
      authEndpoint: pusherConfig.authEndpoint,
      authBearerToken: commonConfig.authBearerToken,
      walletpub: walletpub,
      activityTimeoutMs: pusherConfig.activityTimeoutMs,
      pongTimeoutMs: pusherConfig.pongTimeoutMs,
      waitTimeoutSeconds: pusherConfig.waitTimeoutSeconds,
      showHelp: showHelp,
    );
  }
}

class _RawRxRunner {
  final RawRxConfig config;
  final StreamController<InboundFrame> _framesController = StreamController<InboundFrame>.broadcast();
  final List<StreamSubscription<dynamic>> _channelSubscriptions = <StreamSubscription<dynamic>>[];

  late final PusherChannelsClient _client;
  late final StreamSubscription<PusherChannelsClientLifeCycleState> _lifecycleSubscription;
  Channel? _channel;
  Completer<void>? _subscriptionCompleter;
  bool _connected = false;
  bool _subscribed = false;

  _RawRxRunner(this.config) {
    _client = PusherChannelsClient.websocket(
      options: PusherChannelsOptions.fromHost(scheme: config.scheme, host: config.host, port: config.port, key: config.key),
      defaultActivityDuration: Duration(milliseconds: config.activityTimeoutMs),
      waitForPongDuration: Duration(milliseconds: config.pongTimeoutMs),
      connectionErrorHandler: (error, stackTrace, refresh) {
        stderr.writeln('[raw_rx] connection error: ${error?.message ?? error}');
        refresh();
      },
    );

    _lifecycleSubscription = _client.lifecycleStream.listen((state) {
      unawaited(_handleLifecycle(state));
    });
  }

  late final PusherInboundRuntime runtime = PusherInboundRuntime(
    frames: _framesController.stream,
    connect: _connect,
    disconnect: _disconnect,
    waitForConnection: _waitForConnection,
    isConnected: () => _connected,
    onFilteredEvent: (eventName, payload) {
      stdout.writeln(jsonEncode(<String, dynamic>{'kind': 'filtered', 'name': eventName, 'payload': payload}));
    },
  );

  Future<void> _connect() async {
    await _client.connect();
  }

  Future<void> _waitForConnection(Duration timeout) async {
    if (_connected && _subscribed) return;
    _subscriptionCompleter = Completer<void>();
    if (_connected) {
      _ensureSubscribed();
    }
    await _client.connect();
    await _subscriptionCompleter!.future.timeout(timeout);
    _subscriptionCompleter = null;
  }

  Future<void> _disconnect() async {
    _connected = false;
    _subscribed = false;
    await _cancelChannelSubscriptions();
    await _client.disconnect();
  }

  Future<void> _handleLifecycle(PusherChannelsClientLifeCycleState state) async {
    stdout.writeln('[raw_rx] lifecycle=${state.name}');
    if (state == PusherChannelsClientLifeCycleState.establishedConnection) {
      _connected = true;
      _ensureSubscribed();
      return;
    }

    if (state == PusherChannelsClientLifeCycleState.disconnected) {
      _connected = false;
      _subscribed = false;
      await _cancelChannelSubscriptions();
      _subscriptionCompleter?.completeError(StateError('Disconnected before subscription succeeded'));
      _subscriptionCompleter = null;
    }
  }

  void _ensureSubscribed() {
    if (_subscribed) return;
    _subscribed = true;

    if (config.isPrivateChannel) {
      _channel = _client.privateChannel(
        config.channelName,
        authorizationDelegate: EndpointAuthorizableChannelTokenAuthorizationDelegate.forPrivateChannel(
          authorizationEndpoint: Uri.parse(config.authEndpoint),
          headers: <String, String>{
            'Content-Type': 'application/json',
            if (config.authBearerToken.isNotEmpty) 'Authorization': 'Bearer ${config.authBearerToken}',
            if (config.walletpub.isNotEmpty) 'walletpub': config.walletpub,
          },
          onAuthFailed: (error, stackTrace) {
            stderr.writeln('[raw_rx] auth failed: ${error?.message ?? error}');
          },
        ),
      );
    } else {
      _channel = _client.publicChannel(config.channelName);
    }

    final channel = _channel;
    if (channel == null) return;

    _channelSubscriptions.add(
      channel.bindToAll().listen((event) {
        _framesController.add(InboundFrame(name: event.name, data: event.data));
      }),
    );

    _channelSubscriptions.add(
      channel.whenSubscriptionSucceeded().listen((event) {
        stdout.writeln('[raw_rx] subscription succeeded for ${event.channelName}');
        _subscriptionCompleter?.complete();
      }),
    );

    _channelSubscriptions.add(
      channel.onSubscriptionError().listen((event) {
        stderr.writeln('[raw_rx] subscription error: ${event.data}');
        if (_subscriptionCompleter != null && !_subscriptionCompleter!.isCompleted) {
          _subscriptionCompleter!.completeError(StateError('Subscription error: ${event.data}'));
        }
      }),
    );

    channel.subscribe();
  }

  Future<void> _cancelChannelSubscriptions() async {
    for (final sub in _channelSubscriptions) {
      await sub.cancel();
    }
    _channelSubscriptions.clear();
    _channel?.unsubscribe();
  }

  Future<void> dispose() async {
    await _disconnect();
    await _lifecycleSubscription.cancel();
    await _framesController.close();
  }
}

void _printUsage() {
  stdout.writeln('''
raw_rx: stream raw + mapped inbound events from Pusher.

Usage:
  dart run tools/raw_rx.dart [options]

Options (defaults):
  --scheme=$kDefaultPusherScheme
  --host=$kDefaultPusherHost
  --port=$kDefaultPusherPort
  --key=$kDefaultPusherKey
  --channel=private-messages.<walletpub>
  --private=true
  --auth-endpoint=$kDefaultPusherAuthEndpoint
  --auth-bearer-token=
  --walletpub=default
  --activity-timeout-ms=$kDefaultActivityTimeoutMs
  --pong-timeout-ms=$kDefaultPongTimeoutMs
  --wait-timeout-seconds=10
  --help

Example:
  dart run tools/raw_rx.dart \\
    --host=ws.example.com \\
    --key=my-pusher-key \\
    --channel=private-abc123 \\
    --auth-endpoint=https://api.example.com/api/v3/pusher-auth \\
    --auth-bearer-token=<jwt>
''');
}
