import 'dart:async';
import 'dart:convert';

import 'package:dart_pusher_channels/dart_pusher_channels.dart';
import 'package:comm_pipe/src/transport/impl/pusher_additional_channels.dart';

import 'http/default_http.dart';
import 'inbound_transport.dart';
import 'outbound_transport.dart';
import 'pusher_batch_auth.dart';
import 'pusher_socket.dart';

/// AM-2611 — a host's HTTP POST for the private-channel authorization
/// ([PusherChannelsRuntimeConfig.authPost]). The same shape as the batch
/// transport's injected [HttpBatchPost]: the request in, the status and body out.
typedef PusherChannelAuthPost = HttpBatchPost;

/// AM-2611 — the bound on a host's authorization POST
/// ([PusherChannelsRuntimeConfig.authPost]): twice [subscriptionAckTimeout],
/// or 60 s when that deadline is disabled (`<= Duration.zero`).
///
/// It must not expire before the reconnect ladder has torn a hung attempt
/// down. Native's POST (the library's own `http.post`) has no timeout: the ack
/// deadline notices a hung one, the ladder hard-resets about half a second
/// later, and whatever the POST ends in is dropped, because by then the channel
/// is unsubscribed or a newer authorization has started. A host POST that
/// timed out first, while it was still the latest attempt, would count as a
/// second failure of an attempt the ladder already replaces. The ack deadline
/// itself is not enough, since the POST starts after its clock does (the token
/// provider runs first). Twice the deadline leaves a whole deadline of margin.
Duration _hostAuthPostTimeout(Duration subscriptionAckTimeout) =>
    subscriptionAckTimeout > Duration.zero ? subscriptionAckTimeout * 2 : const Duration(seconds: 60);

/// AM-2611 — a channel authorization sent through
/// [PusherChannelsRuntimeConfig.authPost] was not answered with a signature:
/// a status other than 200, or no `auth` string in the body. It names the
/// status only: the endpoint and the body can carry identifiers.
class PusherChannelAuthRejected implements Exception {
  const PusherChannelAuthRejected(this.statusCode);

  final int statusCode;

  @override
  String toString() =>
      statusCode == 200 ? 'PusherChannelAuthRejected(HTTP 200 without an auth signature)' : 'PusherChannelAuthRejected(HTTP $statusCode)';
}

/// Whether the server refused a channel authorization: a 401 or 403, however it was asked. Any other end of the request says nothing about
/// the token: a server in trouble, no network, no answer in time.
bool isChannelAuthRefusal(Object? error) => switch (error) {
  PusherChannelAuthRejected(:final int statusCode) => _isRefusal(statusCode),
  EndpointAuthorizableChannelTokenAuthorizationException(:final response) => _isRefusal(response.statusCode),
  _ => false,
};

bool _isRefusal(int statusCode) => statusCode == 401 || statusCode == 403;

/// PRD-253 — the three channel streams plus its subscribe/unsubscribe hooks,
/// flattened into plain Dart types.
///
/// Exists so the runner never touches `Channel` directly. `Channel` is an
/// abstract class with a large protected surface, so a test double for it is
/// impractical; a value object carrying streams and two closures is trivial to
/// fake. That is the difference between the runner's state machine being
/// testable and not — and it was previously not, which is why the
/// never-re-subscribe defect (PRD-253 D1) shipped with zero coverage.
class PusherChannelBinding {
  /// Every event received on the channel, already mapped to the transport's
  /// wire-level frame type.
  final Stream<InboundFrame> frames;

  /// Emits the channel name on `pusher_internal:subscription_succeeded`.
  final Stream<String> subscriptionSucceeded;

  /// Emits the raw error payload on `pusher:subscription_error`.
  final Stream<String> subscriptionErrors;

  /// Sends `pusher:subscribe` for the **current** socket. Must be callable
  /// repeatedly: the private-channel auth signature is bound to `socket_id`, so
  /// a subscription never survives a reconnect.
  final void Function() subscribe;

  /// Sends `pusher:unsubscribe` and marks the channel unsubscribed.
  final void Function() unsubscribe;

  const PusherChannelBinding({
    required this.frames,
    required this.subscriptionSucceeded,
    required this.subscriptionErrors,
    required this.subscribe,
    required this.unsubscribe,
  });
}

/// PRD-253 — narrow seam over `dart_pusher_channels`.
///
/// The runner drives its whole lifecycle/subscription state machine through
/// this interface, so tests can supply a fake and assert the behaviours that
/// actually matter: that a re-established socket is re-subscribed, that a
/// hanging connect cannot latch `connecting`, and — critically — that the frame
/// stream is bound exactly **once** per channel (a second binding would
/// duplicate every inbound message on every platform).
abstract class PusherClientAdapter {
  /// Registers the connection-error sink. Called once by the runner before any
  /// connect. `refresh` is the library-supplied cheap-recovery handle, valid
  /// only for the error it accompanies.
  void registerConnectionErrorHandler(void Function(Object? error, void Function() refresh) handler);

  /// Connection-lifecycle transitions reported by the underlying client.
  Stream<PusherChannelsClientLifeCycleState> get lifecycleStream;

  /// Opens the connection. Implementations must not add their own timeout — the
  /// runner owns the bound (PRD-253 WS-1).
  Future<void> connect();

  /// Closes the connection.
  Future<void> disconnect();

  /// Creates (or returns the library's cached) channel and exposes its streams.
  ///
  /// [onAuthFailed] is invoked when the channel authorization endpoint rejects
  /// or fails. A cached channel keeps the delegate of the call that created it,
  /// so its [onAuthFailed] is the one that fires. The private-channel bearer
  /// token, by contrast, must be read at each authorization (AM-2622).
  PusherChannelBinding bindChannel({required void Function(Object? error) onAuthFailed});

  /// PRD-253 — discard the underlying client so the next use builds a fresh one.
  ///
  /// This is the escape hatch for a wedge **inside** `dart_pusher_channels`
  /// itself: its lifecycle controller has a one-way `_isDisposed` latch that
  /// permanently kills state transitions and its event controller, and its
  /// channel cache (`_channelsMap`) is only cleared by `dispose()`. No amount of
  /// disconnect/connect can recover from that — only a new client object can,
  /// which is exactly what the user achieves by restarting the app.
  ///
  /// [lifecycleStream] returns a NEW stream afterwards, so callers **must**
  /// re-subscribe. The registered connection-error handler is retained.
  Future<void> recycle();
}

/// Production [PusherClientAdapter] backed by `dart_pusher_channels`.
///
/// The client is constructed lazily so the runner can register its error
/// handler first — the library takes `connectionErrorHandler` as a constructor
/// argument and offers no setter.
class DartPusherChannelsClientAdapter implements PusherClientAdapter, PusherAdditionalChannelAdapter {
  DartPusherChannelsClientAdapter({required this.config});

  final PusherChannelsRuntimeConfig config;

  void Function(Object? error, void Function() refresh)? _handler;
  PusherChannelsClient? _clientOrNull;
  final Map<String, void Function(Object? error)> _additionalAuthHandlers = <String, void Function(Object? error)>{};
  final Map<String, StreamController<String>> _additionalRefusals = <String, StreamController<String>>{};
  final Set<String> _visitedAdditionalChannels = <String>{};

  PusherChannelsClient get _client => _clientOrNull ??= _createClient();

  PusherChannelsClient _createClient() {
    final PusherChannelsOptions options = PusherChannelsOptions.fromHost(
      scheme: config.scheme,
      host: config.host,
      port: config.port,
      key: config.key,
    );
    return PusherChannelsClient.custom(
      // A new connection per call. The library closes the previous one on
      // every lifecycle change and must not be handed the same instance.
      connectionDelegate: () => openPusherConnection(options.uri),
      defaultActivityDuration: config.activityTimeout,
      activityDurationOverride: config.activityDurationOverride,
      waitForPongDuration: config.pongTimeout,
      connectionErrorHandler: (dynamic error, StackTrace trace, void Function() refresh) {
        _handler?.call(error, refresh);
      },
    );
  }

  @override
  void registerConnectionErrorHandler(void Function(Object? error, void Function() refresh) handler) {
    _handler = handler;
  }

  @override
  Stream<PusherChannelsClientLifeCycleState> get lifecycleStream => _client.lifecycleStream;

  @override
  Future<void> connect() => _client.connect();

  @override
  Future<void> disconnect() => _client.disconnect();

  @override
  Future<void> recycle() async {
    final PusherChannelsClient? old = _clientOrNull;
    // Drop the reference FIRST: `dispose()` can throw
    // (`PusherChannelsClientDisposedException` when already disposed), and a
    // recycle that fails half-way must still hand out a fresh client rather than
    // keep serving the wedged one.
    _clientOrNull = null;
    _visitedAdditionalChannels.clear();
    if (old == null) return;
    try {
      old.dispose();
    } catch (_) {
      // Already disposed, or disposing threw — either way the reference is gone.
    }
  }

  /// The `onAuthFailed` of the latest [bindChannel]. The library keeps the
  /// channel, and so the delegate built at the FIRST bind, for the life of the
  /// client; that delegate reports here, so a re-bind is still told.
  void Function(Object? error)? _onAuthFailed;

  /// Refusals the delegate reported, for [PusherChannelBinding.subscriptionErrors].
  final StreamController<String> _refusals = StreamController<String>.broadcast();

  /// AM-2611 — an authorization failed (the token provider threw, or the
  /// endpoint refused). `dart_pusher_channels` keeps the channel's LAST
  /// authorization and, when a new one fails, still subscribes with it: the
  /// previous signature went out again over the new socket. So the channel is
  /// unsubscribed first, synchronously, while its `subscribe()` still awaits
  /// the delegate: it then stops before it sends. That also silences the
  /// library's own failure report, so it is made here, the same two ways —
  /// and, as the library does, not for a channel already unsubscribed (the
  /// delegate drops a failure a newer authorization superseded).
  void _refuse(Channel channel, Object error) {
    if (channel.state?.status == ChannelStatus.unsubscribed) {
      return;
    }
    channel.unsubscribe();
    _onAuthFailed?.call(error);
    // A fixed phrase and the error's type: never the channel name, which
    // carries the address and the device token.
    _refusals.add('channel authorization refused (${error.runtimeType})');
  }

  @override
  PusherChannelBinding bindChannel({required void Function(Object? error) onAuthFailed}) {
    if (!config.isPrivateChannel) {
      final Channel channel = _client.publicChannel(config.channelName);
      return PusherChannelBinding(
        frames: channel.bindToAll().map(
          (ChannelReadEvent event) => InboundFrame(name: event.name, data: event.data, channelName: event.channelName),
        ),
        subscriptionSucceeded: channel.whenSubscriptionSucceeded().map((ChannelReadEvent event) => event.channelName),
        subscriptionErrors: channel.onSubscriptionError().map((ChannelReadEvent event) => '${event.data}'),
        subscribe: channel.subscribe,
        unsubscribe: channel.unsubscribe,
      );
    }
    _onAuthFailed = onAuthFailed;
    late final Channel channel;
    channel = _client.privateChannel(
      config.channelName,
      authorizationDelegate: _BearerPrivateChannelAuthorizationDelegate(
        authorizationEndpoint: config.authEndpoint,
        tokenProvider: config.authBearerTokenProvider,
        onRefused: (Object error) => _refuse(channel, error),
        hostPost: config.authPost,
        hostPostTimeout: _hostAuthPostTimeout(config.subscriptionAckTimeout),
      ),
    );
    final Stream<String> libraryErrors = channel.onSubscriptionError().map((ChannelReadEvent event) => '${event.data}');
    return PusherChannelBinding(
      frames: channel.bindToAll().map(
        (ChannelReadEvent event) => InboundFrame(name: event.name, data: event.data, channelName: event.channelName),
      ),
      subscriptionSucceeded: channel.whenSubscriptionSucceeded().map((ChannelReadEvent event) => event.channelName),
      // The server's `pusher:subscription_error`, and the refusals [_refuse]
      // reports in place of the library.
      subscriptionErrors: Stream<String>.multi((MultiStreamController<String> controller) {
        final List<StreamSubscription<String>> subscriptions = <StreamSubscription<String>>[
          libraryErrors.listen(controller.add, onError: controller.addError),
          _refusals.stream.listen(controller.add),
        ];
        controller.onCancel = () =>
            Future.wait(<Future<void>>[for (final StreamSubscription<String> subscription in subscriptions) subscription.cancel()]);
      }),
      subscribe: channel.subscribe,
      unsubscribe: channel.unsubscribe,
    );
  }

  @override
  PusherChannelBinding bindAdditionalChannel(String name, {required void Function(Object? error) onAuthFailed}) {
    if (name == config.channelName) throw ArgumentError('The primary subscription cannot be an additional channel');
    if (!_visitedAdditionalChannels.contains(name) && _visitedAdditionalChannels.length >= 256) {
      throw const PusherAdditionalChannelCacheFull();
    }
    _visitedAdditionalChannels.add(name);
    _additionalAuthHandlers[name] = onAuthFailed;
    final StreamController<String> refusals = _additionalRefusals.putIfAbsent(name, () => StreamController<String>.broadcast());
    late final Channel channel;
    void refused(Object error) {
      if (channel.state?.status == ChannelStatus.unsubscribed) return;
      channel.unsubscribe();
      _additionalAuthHandlers[name]?.call(error);
      _additionalRefusals[name]?.add('additional authorization refused');
    }

    final PusherBatchAuthorizer? batch = _batchAuthorizerFor(name);
    channel = _client.privateChannel(
      name,
      authorizationDelegate: batch != null
          ? _BatchedPrivateChannelAuthorizationDelegate(
              authorizationEndpoint: config.authEndpoint,
              tokenProvider: config.authBearerTokenProvider,
              authorizer: batch,
              onRefused: refused,
            )
          : _BearerPrivateChannelAuthorizationDelegate(
              authorizationEndpoint: config.authEndpoint,
              tokenProvider: config.authBearerTokenProvider,
              hostPost: config.authPost,
              hostPostTimeout: _hostAuthPostTimeout(config.subscriptionAckTimeout),
              onRefused: refused,
            ),
    );
    return PusherChannelBinding(
      frames: channel.bindToAll().map(
        (ChannelReadEvent event) => InboundFrame(name: event.name, data: event.data, channelName: event.channelName),
      ),
      subscriptionSucceeded: channel.whenSubscriptionSucceeded().map((ChannelReadEvent event) => event.channelName),
      subscriptionErrors: Stream<String>.multi((MultiStreamController<String> controller) {
        final List<StreamSubscription<String>> subscriptions = <StreamSubscription<String>>[
          channel.onSubscriptionError().map((ChannelReadEvent _) => 'additional subscription rejected').listen(controller.add),
          refusals.stream.listen(controller.add),
        ];
        controller.onCancel = () => Future.wait(<Future<void>>[for (final StreamSubscription<String> sub in subscriptions) sub.cancel()]);
      }),
      subscribe: channel.subscribe,
      unsubscribe: () {
        channel.unsubscribe();
        batch?.release(name);
        _additionalAuthHandlers.remove(name);
        final StreamController<String>? removed = _additionalRefusals.remove(name);
        if (removed != null) unawaited(removed.close());
      },
    );
  }
}

/// The batch path for [name], when the config opts it in and the host posts.
extension on DartPusherChannelsClientAdapter {
  PusherBatchAuthorizer? _batchAuthorizerFor(String name) {
    final PusherBatchAuth? batch = config.batchAuth;
    if (batch == null || !batch.applies(name)) return null;
    return _batchAuthorizers[this] ??= PusherBatchAuthorizer(
      config: batch,
      endpoint: config.authEndpoint,
      // The host's POST when it sends one, else the transport's own.
      post: config.authPost ?? defaultBatchPost,
      timeout: _hostAuthPostTimeout(config.subscriptionAckTimeout),
    );
  }
}

/// One batch authorizer per adapter, created on its first batched channel.
final Expando<PusherBatchAuthorizer> _batchAuthorizers = Expando<PusherBatchAuthorizer>('pusher batch auth');

/// A channel [PusherBatchAuth] covers: its authorization rides the batch of
/// its socket. A failure reports through [onRefused] exactly as the single
/// delegate's does, so the channel's refusal path is unchanged.
class _BatchedPrivateChannelAuthorizationDelegate
    implements EndpointAuthorizableChannelAuthorizationDelegate<PrivateChannelAuthorizationData> {
  _BatchedPrivateChannelAuthorizationDelegate({
    required this.authorizationEndpoint,
    required this.tokenProvider,
    required this.authorizer,
    required this.onRefused,
  });

  final Uri authorizationEndpoint;
  final FutureOr<String> Function()? tokenProvider;
  final PusherBatchAuthorizer authorizer;
  final void Function(Object error) onRefused;

  @override
  EndpointAuthFailedCallback? get onAuthFailed => null;

  int _started = 0;

  @override
  Future<PrivateChannelAuthorizationData> authorizationData(String socketId, String channelName) async {
    final int attempt = ++_started;
    try {
      final String token = await (tokenProvider?.call() ?? '');
      final String auth = await authorizer.authorize(socketId: socketId, channelName: channelName, token: token);
      return PrivateChannelAuthorizationData(authKey: auth);
    } catch (error) {
      if (attempt == _started) onRefused(error);
      rethrow;
    }
  }
}

/// The library retains channels by name until recycle. Bound that cache even
/// when a session visits many chats; the runner rebuilds through its normal
/// recovery path and resubscribes the primary and desired auxiliary channels.
final class PusherAdditionalChannelCacheFull implements Exception {
  const PusherAdditionalChannelCacheFull();
}

/// AM-2622 — private-channel authorization that reads the bearer token **each
/// time the channel authorizes**, not once when it is bound.
///
/// `dart_pusher_channels` caches a channel by name for the life of the client,
/// together with the delegate it was created with, and authorizes through that
/// delegate on every `subscribe()`. A headers map built at bind time therefore
/// froze the first token: every re-subscription after a reconnect, and every
/// later [DartPusherChannelsClientAdapter.bindChannel] on the same client,
/// re-sent it after the app had rotated its access token. Only
/// [PusherClientAdapter.recycle] cleared it.
///
/// The POST itself is still the library's
/// [EndpointAuthorizableChannelTokenAuthorizationDelegate], built per request,
/// so the form body, content type, response parsing and failure type stay
/// exactly the library's — unless the host sends it ([hostPost], AM-2611):
/// then the library posts nothing, and the same request goes out through the
/// host's own HTTP client.
class _BearerPrivateChannelAuthorizationDelegate
    implements EndpointAuthorizableChannelAuthorizationDelegate<PrivateChannelAuthorizationData> {
  _BearerPrivateChannelAuthorizationDelegate({
    required this.authorizationEndpoint,
    required this.tokenProvider,
    required this.onRefused,
    this.hostPost,
    required this.hostPostTimeout,
  });

  final Uri authorizationEndpoint;
  final FutureOr<String> Function()? tokenProvider;

  /// [PusherChannelsRuntimeConfig.authPost]: `null` lets the library post.
  final PusherChannelAuthPost? hostPost;

  /// [hostPost]'s bound ([_hostAuthPostTimeout]).
  final Duration hostPostTimeout;

  /// Told, synchronously and before the failure is rethrown, of a failed
  /// authorization that is still the latest ([DartPusherChannelsClientAdapter._refuse]).
  final void Function(Object error) onRefused;

  /// Unused: [onRefused] reports every failure, and the library's own report
  /// is silenced by the unsubscribe it makes first.
  @override
  EndpointAuthFailedCallback? get onAuthFailed => null;

  /// Authorizations started. The library starts one per `subscribe()` and
  /// ignores the failure of any but the latest; so does [onRefused].
  int _started = 0;

  @override
  Future<PrivateChannelAuthorizationData> authorizationData(String socketId, String channelName) async {
    final int attempt = ++_started;
    try {
      // Awaited BEFORE the request is built: a provider that throws refuses
      // the authorization without sending anything.
      final String token = await (tokenProvider?.call() ?? '');
      final PusherChannelAuthPost? post = hostPost;
      if (post != null) {
        return await _authorizeThroughHost(post, token, socketId, channelName);
      }
      final EndpointAuthorizableChannelTokenAuthorizationDelegate<PrivateChannelAuthorizationData> request =
          EndpointAuthorizableChannelTokenAuthorizationDelegate.forPrivateChannel(
            authorizationEndpoint: authorizationEndpoint,
            headers: <String, String>{'Authorization': 'Bearer $token'},
          );
      return await request.authorizationData(socketId, channelName);
    } catch (error) {
      if (attempt == _started) {
        onRefused(error);
      }
      rethrow;
    }
  }

  /// AM-2611 — the request the library would send, through [post]: the same
  /// headers (the bearer and the form content type) and the same url-encoded
  /// body, and its answer read as the library reads one (HTTP 200 and a JSON
  /// object with an `auth` string).
  Future<PrivateChannelAuthorizationData> _authorizeThroughHost(
    PusherChannelAuthPost post,
    String token,
    String socketId,
    String channelName,
  ) async {
    final HttpBatchPostResponse response = await post(
      uri: authorizationEndpoint,
      // The provider's real token (a diff view may mask this literal): its
      // exact value is pinned by test/transport/impl/pusher_client_adapter_auth_test.dart
      // (`Bearer tok-1` through the host POST).
      headers: <String, String>{'Authorization': 'Bearer $token', 'content-type': 'application/x-www-form-urlencoded'},
      body: 'socket_id=${Uri.encodeQueryComponent(socketId)}&channel_name=${Uri.encodeQueryComponent(channelName)}',
      timeout: hostPostTimeout,
    );
    if (response.statusCode != 200) {
      throw PusherChannelAuthRejected(response.statusCode);
    }
    Object? decoded;
    try {
      decoded = jsonDecode(response.body);
    } on FormatException {
      // Its message quotes the body.
      decoded = null;
    }
    final Object? auth = decoded is Map ? decoded['auth'] : null;
    if (auth is! String) {
      throw const PusherChannelAuthRejected(200);
    }
    return PrivateChannelAuthorizationData(authKey: auth);
  }
}
