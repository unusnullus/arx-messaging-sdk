import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:comm_pipe/src/transport/impl/pusher_socket_io.dart';
import 'package:crypto/crypto.dart';
import 'package:dart_pusher_channels/dart_pusher_channels.dart' show PusherChannelsConnection;
import 'package:test/test.dart';

/// An attempt that is given up leaves no socket behind, whenever that happens.
void main() {
  Future<void> until(bool Function() done, String what) async {
    for (int waited = 0; waited < 5000 && !done(); waited += 10) {
      await Future<void>.delayed(const Duration(milliseconds: 10));
    }
    expect(done(), isTrue, reason: what);
  }

  /// Accepts and says nothing. [heard] counts the connections that sent something.
  Future<({int port, int Function() heard, int Function() open})> silent() async {
    final ServerSocket server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    final List<Socket> peers = <Socket>[];
    addTearDown(() async {
      await server.close();
      for (final Socket peer in peers) {
        peer.destroy();
      }
    });
    final Set<Socket> heard = <Socket>{};
    int open = 0;
    server.listen((Socket peer) {
      peers.add(peer);
      open++;
      peer.listen((_) => heard.add(peer), onDone: () => open--, onError: (Object _) => open--, cancelOnError: true);
    });
    return (port: server.port, heard: () => heard.length, open: () => open);
  }

  List<String> connect(PusherChannelsConnection connection) {
    final List<String> reported = <String>[];
    connection.connect(
      onDoneCallback: () => reported.add('done'),
      onErrorCallback: (dynamic error, StackTrace _) => reported.add('${error.runtimeType}'),
      onEventCallback: reported.add,
    );
    return reported;
  }

  for (final (String name, PusherChannelsConnection Function(Uri) open) in <(String, PusherChannelsConnection Function(Uri))>[
    ('native', (Uri uri) => NativePusherConnection(uri: uri)),
    ('windows', (Uri uri) => WindowsPusherConnection(uri: uri)),
  ]) {
    group(name, () {
      test('closed while the server leaves the TLS handshake unanswered', () async {
        final server = await silent();
        for (int i = 1; i <= 3; i++) {
          final PusherChannelsConnection connection = open(Uri.parse('wss://127.0.0.1:${server.port}/'));
          final List<String> reported = connect(connection);
          await until(() => server.heard() == i, 'attempt $i begins its handshake');
          await connection.close();
          await until(() => server.open() == 0, 'attempt $i is gone');
          expect(reported, isEmpty, reason: 'a close is not an error');
        }
      });

      for (final String scheme in <String>['ws', 'wss']) {
        test('closed before its $scheme connection is there', () async {
          final server = await silent();
          final PusherChannelsConnection connection = open(Uri.parse('$scheme://127.0.0.1:${server.port}/'));
          final List<String> reported = connect(connection);
          await connection.close();
          await Future<void>.delayed(const Duration(milliseconds: 300));
          expect(server.open(), 0);
          expect(reported, isEmpty);
        });
      }

      test('ended by the time limit during the TLS handshake', () async {
        final server = await silent();
        final PusherChannelsConnection connection = open(Uri.parse('wss://127.0.0.1:${server.port}/'));
        // The limit of 20 seconds, shortened.
        final List<String> reported = runZoned(
          () => connect(connection),
          zoneSpecification: ZoneSpecification(
            createTimer: (Zone _, ZoneDelegate parent, Zone zone, Duration duration, void Function() callback) =>
                parent.createTimer(zone, duration == const Duration(seconds: 20) ? const Duration(milliseconds: 300) : duration, callback),
          ),
        );
        await until(() => reported.isNotEmpty, 'the limit is reported');
        expect(reported, <String>['SocketException']);
        expect(server.heard(), 1);
        await until(() => server.open() == 0, 'its socket is gone');
        await connection.close();
      });

      group('a server that does answer the TLS handshake', () {
        late Directory folder;
        SecurityContext? context;

        setUpAll(() async {
          folder = await Directory.systemTemp.createTemp('given_up_attempt_');
          final String key = '${folder.path}/key.pem';
          final String certificate = '${folder.path}/certificate.pem';
          try {
            final ProcessResult made = await Process.run('openssl', <String>[
              ...<String>['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2', '-subj', '/CN=localhost'],
              ...<String>['-keyout', key, '-out', certificate],
            ]);
            if (made.exitCode != 0) return;
          } on ProcessException {
            return;
          }
          context = SecurityContext()
            ..useCertificateChain(certificate)
            ..usePrivateKey(key);
        });
        tearDownAll(() => folder.delete(recursive: true));

        /// Answers the handshake once [answer] completes, and a request with an upgrade, or with a [redirect].
        Future<({int port, int Function() heard, int Function() open, int Function() upgraded})> answering(
          Future<void> answer, {
          Uri? redirect,
        }) async {
          final ServerSocket server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
          addTearDown(server.close);
          int heard = 0;
          int open = 0;
          int upgraded = 0;
          server.listen((Socket peer) async {
            open++;
            try {
              final Completer<Uint8List> hello = Completer<Uint8List>();
              late final StreamSubscription<Uint8List> beforeTls;
              beforeTls = peer.listen((Uint8List bytes) {
                beforeTls.pause();
                hello.complete(bytes);
              });
              final Uint8List begun = await hello.future;
              heard++;
              await answer;
              final SecureSocket secure = await SecureSocket.secureServer(peer, context, bufferedData: begun);
              final BytesBuilder request = BytesBuilder();
              await for (final List<int> bytes in secure) {
                if (upgraded > 0) continue;
                request.add(bytes);
                final RegExpMatch? key = RegExp(
                  r'^sec-websocket-key: *(\S+)[^]*\r\n\r\n$',
                  caseSensitive: false,
                  multiLine: true,
                ).firstMatch(utf8.decode(request.toBytes()));
                if (key == null) continue;
                if (redirect != null) {
                  request.clear();
                  secure.write('HTTP/1.1 302 Found\r\nLocation: $redirect\r\nContent-Length: 0\r\n\r\n');
                  continue;
                }
                upgraded++;
                final String accept = base64Encode(sha1.convert(utf8.encode('${key[1]}258EAFA5-E914-47DA-95CA-C5AB0DC85B11')).bytes);
                secure
                  ..write('HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n')
                  ..write('Sec-WebSocket-Accept: $accept\r\n\r\n')
                  ..add(<int>[0x81, 5, ...utf8.encode('hello')]);
              }
              await secure.close();
            } on Object {
              // The client is gone.
            } finally {
              open--;
            }
          });
          return (port: server.port, heard: () => heard, open: () => open, upgraded: () => upgraded);
        }

        /// Asks [accepts] about the certificate, in the middle of the handshake.
        PusherChannelsConnection trusting(Uri uri, bool Function() accepts) => HttpOverrides.runZoned(
          () => open(uri),
          createHttpClient: (SecurityContext? _) => _plainClient()
            ..idleTimeout = const Duration(milliseconds: 100)
            ..badCertificateCallback = (X509Certificate _, String _, int _) => accepts(),
        );

        test('connects, and a certificate that is not valid is still refused', () async {
          if (context == null) return markTestSkipped('needs openssl');
          final server = await answering(Future<void>.value());
          final Uri uri = Uri.parse('wss://127.0.0.1:${server.port}/');
          final PusherChannelsConnection good = trusting(uri, () => true);
          final List<String> ofGood = connect(good);
          await until(() => ofGood.isNotEmpty, 'the frame arrives');
          expect(ofGood, <String>['hello']);
          final List<String> ofRefused = connect(open(uri));
          await until(() => ofRefused.isNotEmpty, 'the refusal is reported');
          expect(ofRefused, <String>['HandshakeException']);
          await until(() => server.open() == 1, 'only the good one is left');
          await good.close();
          await until(() => server.open() == 0, 'the good one is closed');
        });

        test('closed in the moment the answer arrives', () async {
          if (context == null) return markTestSkipped('needs openssl');
          final server = await answering(Future<void>.value());
          late final PusherChannelsConnection connection;
          bool answered = false;
          connection = trusting(Uri.parse('wss://127.0.0.1:${server.port}/'), () {
            answered = true;
            unawaited(Future<void>.sync(connection.close));
            return true;
          });
          final List<String> reported = connect(connection);
          await until(() => answered, 'the certificate arrives');
          await until(() => server.open() == 0, 'its socket is gone');
          expect(server.upgraded(), 0);
          expect(reported, isEmpty);
        });

        test('closed after a redirect to a silent server, when the first connection has ended', () async {
          if (context == null) return markTestSkipped('needs openssl');
          final second = await silent();
          final first = await answering(Future<void>.value(), redirect: Uri.parse('https://127.0.0.1:${second.port}/'));
          final PusherChannelsConnection connection = trusting(Uri.parse('wss://127.0.0.1:${first.port}/'), () => true);
          final List<String> reported = connect(connection);
          await until(() => second.heard() == 1 && first.open() == 0, 'only the second is left');
          await Future<void>.delayed(const Duration(milliseconds: 50));
          expect(second.open(), 1);
          await connection.close();
          await until(() => second.open() == 0, 'the second is gone');
          expect(reported, isEmpty);
        });

        test('leaves a connection of the host alone once it is through', () async {
          if (context == null) return markTestSkipped('needs openssl');
          final server = await answering(Future<void>.value());
          final other = await silent();
          late Zone inside;
          final PusherChannelsConnection connection = trusting(Uri.parse('wss://127.0.0.1:${server.port}/'), () {
            inside = Zone.current;
            return true;
          });
          final List<String> reported = connect(connection);
          await until(() => reported.isNotEmpty, 'the frame arrives');
          final Socket ofHost = await inside.run(() => Socket.connect(InternetAddress.loopbackIPv4, other.port));
          ofHost.write('hello');
          await until(() => other.heard() == 1, 'the host is heard');
          await connection.close();
          await until(() => server.open() == 0, 'the attempt is gone');
          expect(other.open(), 1);
          ofHost.destroy();
        });

        test('answers only after the attempt is closed', () async {
          if (context == null) return markTestSkipped('needs openssl');
          final Completer<void> answer = Completer<void>();
          final server = await answering(answer.future);
          bool answered = false;
          final PusherChannelsConnection connection = trusting(Uri.parse('wss://127.0.0.1:${server.port}/'), () => answered = true);
          final List<String> reported = connect(connection);
          await until(() => server.heard() == 1, 'the attempt begins its handshake');
          await connection.close();
          answer.complete();
          await until(() => server.open() == 0, 'its socket is gone');
          expect((answered, server.upgraded()), (false, 0));
          expect(reported, isEmpty);
        });
      });
    });
  }
}

/// Outside of the overrides, which would call themselves.
HttpClient _plainClient() => HttpOverrides.runWithHttpOverrides(HttpClient.new, _NoOverrides());

final class _NoOverrides extends HttpOverrides {}
