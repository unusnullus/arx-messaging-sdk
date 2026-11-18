import 'dart:async';
import 'dart:convert';

import 'outbound_transport.dart';

/// Additional private channels authorized together: one POST of
/// `{socket_id, channel_names}` answers every channel of [applies] that asks
/// within [window] on the same socket, instead of one POST per channel.
///
/// Opt-in per channel name. A channel [applies] does not match, the primary
/// channel and every channel of a transport without this config authorize
/// exactly as before.
final class PusherBatchAuth {
  const PusherBatchAuth({required this.applies, this.window = const Duration(milliseconds: 50), this.maxNames = 50});

  final bool Function(String channelName) applies;
  final Duration window;

  /// The most names one request carries; more go out in further requests.
  final int maxNames;
}

/// The batch answer named no signature for this channel: its per-name
/// `status`, or 200 when the answer had neither.
final class PusherBatchAuthRejected implements Exception {
  const PusherBatchAuthRejected(this.statusCode, {this.retryAfter});

  final int statusCode;
  final Duration? retryAfter;

  @override
  String toString() => 'PusherBatchAuthRejected($statusCode)';
}

/// Coalesces the authorizations [PusherBatchAuth] covers. Each call waits at
/// most [PusherBatchAuth.window] for others of the same socket and bearer.
/// A channel given up is named in the `release` list of the next request, or
/// of one of its own after the window, so the server drops its grant at once
/// instead of when it expires.
final class PusherBatchAuthorizer {
  PusherBatchAuthorizer({required this.config, required this.endpoint, required this.post, required this.timeout});

  final PusherBatchAuth config;
  final Uri endpoint;
  final HttpBatchPost post;
  final Duration timeout;
  final Map<(String, String), _Batch> _open = <(String, String), _Batch>{};

  /// Requests sent, for tests and the health line.
  int requests = 0;

  /// The socket and bearer of the last authorization: a release goes with them.
  (String, String)? _last;

  /// Channels given up and not yet named in a request.
  final Set<String> _released = <String>{};

  /// The signature for [channelName] on [socketId].
  Future<String> authorize({required String socketId, required String channelName, required String token}) {
    final (String, String) key = (socketId, token);
    _last = key;
    _released.remove(channelName);
    final _Batch batch = _open.putIfAbsent(key, () => _Batch(Timer(config.window, () => _flush(key))));
    final Completer<String> answer = batch.names.putIfAbsent(channelName, Completer<String>.new);
    if (batch.names.length >= config.maxNames) _flush(key);
    return answer.future;
  }

  /// [channelName] was given up: the next request releases its grant. One
  /// this socket never authorized has nothing to release.
  void release(String channelName) {
    final (String, String)? key = _last;
    if (key == null || _released.length >= config.maxNames) return;
    _released.add(channelName);
    _open.putIfAbsent(key, () => _Batch(Timer(config.window, () => _flush(key))));
  }

  void _flush((String, String) key) {
    final _Batch? batch = _open.remove(key);
    if (batch == null) return;
    batch.timer.cancel();
    final List<String> released = _released.toList();
    _released.clear();
    if (batch.names.isEmpty && released.isEmpty) return;
    unawaited(_send(key.$1, key.$2, batch.names, released));
  }

  Future<void> _send(String socketId, String token, Map<String, Completer<String>> names, List<String> released) async {
    requests++;
    try {
      final HttpBatchPostResponse response = await post(
        uri: endpoint,
        headers: <String, String>{'Authorization': 'Bearer $token', 'content-type': 'application/json'},
        body: jsonEncode(<String, Object>{
          'socket_id': socketId,
          'channel_names': names.keys.toList(),
          if (released.isNotEmpty) 'release': released,
        }),
        timeout: timeout,
      );
      if (response.statusCode != 200) throw PusherBatchAuthRejected(response.statusCode);
      final Object? decoded = jsonDecode(response.body);
      final Object? channels = decoded is Map ? decoded['channels'] : null;
      if (channels is! List) throw const PusherBatchAuthRejected(200);
      for (final Object? row in channels) {
        if (row is! Map) continue;
        final Object? requested = row['requested'];
        final Completer<String>? answer = requested is String ? names[requested] : null;
        if (answer == null || answer.isCompleted) continue;
        final Object? auth = row['auth'];
        final Object? channel = row['channel'];
        if (auth is String && (channel == null || channel == requested)) {
          answer.complete(auth);
        } else {
          final Object? status = row['status'];
          final Object? retry = row['retry_after_ms'];
          answer.completeError(
            PusherBatchAuthRejected(status is int ? status : 200, retryAfter: retry is int ? Duration(milliseconds: retry) : null),
          );
        }
      }
      for (final Completer<String> answer in names.values) {
        if (!answer.isCompleted) answer.completeError(const PusherBatchAuthRejected(200));
      }
    } catch (error, stack) {
      for (final Completer<String> answer in names.values) {
        if (!answer.isCompleted) answer.completeError(error, stack);
      }
    }
  }

  void dispose() {
    for (final _Batch batch in _open.values) {
      batch.timer.cancel();
      for (final Completer<String> answer in batch.names.values) {
        if (!answer.isCompleted) answer.completeError(StateError('Authorization cancelled'));
      }
    }
    _open.clear();
    _released.clear();
  }
}

final class _Batch {
  _Batch(this.timer);
  final Timer timer;
  final Map<String, Completer<String>> names = <String, Completer<String>>{};
}
