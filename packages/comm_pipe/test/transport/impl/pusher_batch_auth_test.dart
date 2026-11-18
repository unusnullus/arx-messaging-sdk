import 'dart:async';
import 'dart:convert';

import 'package:comm_pipe/src/transport/impl/outbound_transport.dart';
import 'package:comm_pipe/src/transport/impl/pusher_batch_auth.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

/// Additional channels a [PusherBatchAuth] covers authorize in one POST per
/// window and socket; each channel still gets its own signature or refusal.
void main() {
  final Uri endpoint = Uri.parse('https://api.example/api/v3/pusher-auth');

  test('channels asking within the window share one request, and each gets its own answer', () {
    fakeAsync((FakeAsync time) {
      final List<Map<String, dynamic>> bodies = <Map<String, dynamic>>[];
      final List<Map<String, String>> headersSeen = <Map<String, String>>[];
      final PusherBatchAuthorizer authorizer = PusherBatchAuthorizer(
        config: PusherBatchAuth(applies: (String name) => name.startsWith('private-nexogroup.')),
        endpoint: endpoint,
        timeout: const Duration(seconds: 5),
        post: ({required Uri uri, required Map<String, String> headers, required String body, required Duration timeout}) async {
          bodies.add(jsonDecode(body) as Map<String, dynamic>);
          headersSeen.add(headers);
          return HttpBatchPostResponse(
            statusCode: 200,
            body: jsonEncode(<String, dynamic>{
              'channels': <Map<String, dynamic>>[
                <String, dynamic>{'requested': 'private-nexogroup.1.1', 'channel': 'private-nexogroup.1.1', 'auth': 'key:sig1'},
                <String, dynamic>{'requested': 'private-nexogroup.2.1', 'status': 409, 'channel': 'private-nexogroup.2.2'},
                <String, dynamic>{'requested': 'private-nexogroup.3.1', 'status': 425, 'retry_after_ms': 2000},
              ],
            }),
          );
        },
      );
      final Map<String, Object> results = <String, Object>{};
      for (final String name in <String>[
        'private-nexogroup.1.1',
        'private-nexogroup.2.1',
        'private-nexogroup.3.1',
        'private-nexogroup.4.1',
      ]) {
        authorizer
            .authorize(socketId: '123.456', channelName: name, token: 'tok')
            .then<void>(
              (String auth) {
                results[name] = auth;
              },
              onError: (Object error) {
                results[name] = error;
              },
            );
      }
      time.elapse(const Duration(milliseconds: 49));
      expect(bodies, isEmpty);
      time.elapse(const Duration(milliseconds: 2));
      time.flushMicrotasks();
      expect(authorizer.requests, 1);
      expect(bodies.single['socket_id'], '123.456');
      expect(bodies.single['channel_names'], hasLength(4));
      expect(headersSeen.single['Authorization'], 'Bearer tok');
      expect(results['private-nexogroup.1.1'], 'key:sig1');
      expect((results['private-nexogroup.2.1']! as PusherBatchAuthRejected).statusCode, 409);
      expect((results['private-nexogroup.3.1']! as PusherBatchAuthRejected).retryAfter, const Duration(seconds: 2));
      expect((results['private-nexogroup.4.1']! as PusherBatchAuthRejected).statusCode, 200, reason: 'not answered at all');
    });
  });

  test('a full batch goes at once, and a refused request refuses every channel in it', () {
    fakeAsync((FakeAsync time) {
      int posts = 0;
      final PusherBatchAuthorizer authorizer = PusherBatchAuthorizer(
        config: PusherBatchAuth(applies: (String _) => true, maxNames: 2),
        endpoint: endpoint,
        timeout: const Duration(seconds: 5),
        post: ({required Uri uri, required Map<String, String> headers, required String body, required Duration timeout}) async {
          posts++;
          return const HttpBatchPostResponse(statusCode: 403, body: '{}');
        },
      );
      final List<Object> errors = <Object>[];
      for (final String name in <String>['a', 'b', 'c']) {
        authorizer.authorize(socketId: '1.2', channelName: name, token: 't').then((_) {}, onError: errors.add);
      }
      time.flushMicrotasks();
      expect(posts, 1, reason: 'two names fill a batch');
      time.elapse(const Duration(milliseconds: 60));
      expect(posts, 2);
      expect(errors, hasLength(3));
      expect(errors.every((Object error) => error is PusherBatchAuthRejected && error.statusCode == 403), isTrue);
    });
  });

  test('different sockets never share a request', () {
    fakeAsync((FakeAsync time) {
      final List<String> sockets = <String>[];
      final PusherBatchAuthorizer authorizer = PusherBatchAuthorizer(
        config: PusherBatchAuth(applies: (String _) => true),
        endpoint: endpoint,
        timeout: const Duration(seconds: 5),
        post: ({required Uri uri, required Map<String, String> headers, required String body, required Duration timeout}) async {
          sockets.add((jsonDecode(body) as Map<String, dynamic>)['socket_id'] as String);
          return const HttpBatchPostResponse(statusCode: 200, body: '{"channels":[]}');
        },
      );
      authorizer.authorize(socketId: '1.1', channelName: 'a', token: 't').ignore();
      authorizer.authorize(socketId: '2.2', channelName: 'a', token: 't').ignore();
      time.elapse(const Duration(milliseconds: 60));
      expect(sockets..sort(), <String>['1.1', '2.2']);
    });
  });
  test('a channel given up is released with the next request, or with one of its own', () {
    fakeAsync((FakeAsync time) {
      final List<Map<String, dynamic>> bodies = <Map<String, dynamic>>[];
      final PusherBatchAuthorizer authorizer = PusherBatchAuthorizer(
        config: PusherBatchAuth(applies: (String name) => name.startsWith('private-nexogroup.')),
        endpoint: endpoint,
        timeout: const Duration(seconds: 5),
        post: ({required Uri uri, required Map<String, String> headers, required String body, required Duration timeout}) async {
          final Map<String, dynamic> decoded = jsonDecode(body) as Map<String, dynamic>;
          bodies.add(decoded);
          return HttpBatchPostResponse(
            statusCode: 200,
            body: jsonEncode(<String, dynamic>{
              'channels': <Map<String, dynamic>>[
                for (final Object? name in decoded['channel_names'] as List<dynamic>)
                  <String, dynamic>{'requested': name, 'channel': name, 'auth': 'key:sig'},
              ],
            }),
          );
        },
      );
      // Nothing authorized on this socket yet: nothing to release.
      authorizer.release('private-nexogroup.9.1');
      time.elapse(const Duration(milliseconds: 60));
      expect(bodies, isEmpty);

      unawaited(authorizer.authorize(socketId: '1.2', channelName: 'private-nexogroup.1.1', token: 'tok'));
      time.elapse(const Duration(milliseconds: 60));
      expect(bodies.single.containsKey('release'), isFalse, reason: 'a request with nothing given up is as before');

      // Given up alone: one release-only request after the window.
      authorizer.release('private-nexogroup.1.1');
      time.elapse(const Duration(milliseconds: 60));
      time.flushMicrotasks();
      expect(bodies, hasLength(2));
      expect(bodies.last['channel_names'], isEmpty);
      expect(bodies.last['release'], <String>['private-nexogroup.1.1']);
      expect(bodies.last['socket_id'], '1.2');

      // Given up while another asks: both in one request.
      unawaited(authorizer.authorize(socketId: '1.2', channelName: 'private-nexogroup.2.1', token: 'tok'));
      authorizer.release('private-nexogroup.3.1');
      time.elapse(const Duration(milliseconds: 60));
      time.flushMicrotasks();
      expect(bodies, hasLength(3));
      expect(bodies.last['channel_names'], <String>['private-nexogroup.2.1']);
      expect(bodies.last['release'], <String>['private-nexogroup.3.1']);

      // Given up and asked again before the request: it is not released.
      authorizer.release('private-nexogroup.2.1');
      unawaited(authorizer.authorize(socketId: '1.2', channelName: 'private-nexogroup.2.1', token: 'tok'));
      time.elapse(const Duration(milliseconds: 60));
      time.flushMicrotasks();
      expect(bodies.last.containsKey('release'), isFalse);
      authorizer.dispose();
    });
  });
}
