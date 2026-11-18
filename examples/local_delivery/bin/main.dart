import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' show IdentityKeyPair, PreKeyRecord;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:sqlite3/sqlite3.dart';

const EventType messageType = EventType('direct_message', EventChannel.message, batchNode: 'messages.send', encrypt: true, b64encode: true);
final EventTypeRegistry registry = EventTypeRegistry(<EventType>[messageType]);

/// Only the server/realtime delivery port is simulated. The factory, codec,
/// HTTP batch sender, Rust engine, key store and event store are the SDK's.
final class LocalInbound implements InboundTransport {
  final StreamController<RawInboundEvent> controller = StreamController<RawInboundEvent>.broadcast();
  bool connected = false;
  @override
  Stream<RawInboundEvent> get events => controller.stream;
  @override
  Stream<void> get liveness => const Stream<void>.empty();
  @override
  Stream<InboundTransportConnectionState> get connectionEvents => const Stream<InboundTransportConnectionState>.empty();
  @override
  Future<void> confirmAccepted(RawInboundEvent event) async {}
  @override
  bool get isConnected => connected;
  @override
  Future<void> connect() async => connected = true;
  @override
  Future<void> disconnect() async => connected = false;
  @override
  Future<void> reconnect() => connect();
  @override
  Future<void> rebuild() => connect();
  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) async {
    if (!connected) throw StateError('Local inbound is disconnected');
  }
}

final class LocalServer {
  LocalServer(this.http);
  final HttpServer http;
  final Map<String, LocalInbound> receivers = <String, LocalInbound>{};
  final Map<String, RemotePreKeyData> bundles = <String, RemotePreKeyData>{};
  final Map<String, Database> content = <String, Database>{};
  final List<RawInboundEvent> captured = <RawInboundEvent>[];
  final Set<String> acknowledged = <String>{};
  final List<Object> failures = <Object>[];
  StreamSubscription<HttpRequest>? subscription;

  Uri get endpoint => Uri.parse('http://127.0.0.1:${http.port}/api/v3/batch');

  void start() {
    subscription = http.listen((HttpRequest request) {
      unawaited(
        handle(request).catchError((Object error, StackTrace stack) {
          failures.add(error);
          request.response.statusCode = 500;
          return request.response.close();
        }),
      );
    });
  }

  Iterable<Map<String, dynamic>> envelopes(Object? value) sync* {
    if (value is Map<String, dynamic>) {
      if (value.containsKey('uuid') && value.containsKey('payload')) {
        yield value;
      } else {
        for (final Object? child in value.values) {
          yield* envelopes(child);
        }
      }
    } else if (value is List<dynamic>) {
      for (final Object? child in value) {
        yield* envelopes(child);
      }
    }
  }

  Future<void> handle(HttpRequest request) async {
    final String sender = request.headers.value('x-example-sender')!;
    final Object? body = jsonDecode(await utf8.decodeStream(request));
    final Map<String, String> accepted = <String, String>{};
    for (final Map<String, dynamic> row in envelopes(body)) {
      final RawInboundEvent raw = RawInboundEvent(
        id: row['uuid'] as String,
        name: row['type'] as String,
        data: row['payload'] as String,
        senderAddr: sender,
        timestamp: int.parse(row['timestamp'] as String),
        seqno: row['seqno'] as int?,
      );
      if (raw.name == EventType.commPipeAck.wireValue) {
        final Map<String, dynamic> ack = jsonDecode(raw.data) as Map<String, dynamic>;
        for (final dynamic id in ack['acknowledgedEventUuids'] as List<dynamic>) {
          if (content[sender]!.select('SELECT id FROM content WHERE id = ?', <Object?>[id]).isEmpty) {
            throw StateError('Peer ACK preceded durable content: $id');
          }
          acknowledged.add(id as String);
        }
      } else if (raw.name == messageType.wireValue) {
        if (raw.data.contains('synthetic-secret')) throw StateError('Plaintext reached the HTTP server');
        captured.add(raw);
      }
      final LocalInbound target = receivers[row['to']]!;
      target.controller.add(raw);
      if (raw.name == messageType.wireValue) target.controller.add(raw);
      accepted[raw.id] = 'accepted';
    }
    request.response.headers.contentType = ContentType.json;
    request.response.write(jsonEncode(<String, Object>{'success': true, 'events': accepted}));
    await request.response.close();
  }

  Future<void> close() async {
    await http.close(force: true);
    await subscription?.cancel();
  }
}

final class ExampleClock implements Clock {
  const ExampleClock();
  @override
  Future<DateTime> now() async => DateTime.now();
}

final class Endpoint {
  Endpoint(this.name, this.keys, this.protocol, this.events, this.content, this.inbound, this.messenger);
  final String name;
  final SignalKeyDatabase keys;
  final SqliteProtocolStore protocol;
  final EventStore events;
  final Database content;
  final LocalInbound inbound;
  final SecureMessenger messenger;
  StreamSubscription<Envelope>? subscription;
  Future<void> commits = Future<void>.value();
  int deliveries = 0;

  static Future<Endpoint> open(String name, Directory dir, LocalServer server, {required bool fresh}) async {
    final SignalKeyDatabase keys = await SignalKeyDatabase.open('${dir.path}/$name-keys.db');
    final SqliteProtocolStore protocol = SqliteProtocolStore(dao: keys.dao, localRegistrationId: name == 'alice' ? 101 : 102);
    if (fresh) {
      final RegistrationKeys material = await SignalKeyGenerator().generateRegistrationKeys(preKeyCount: 1, kyberLastResortPreKeyId: 100);
      await protocol.setLocalIdentityKeyPair(material.identityKeyPair);
      await protocol.storeSignedPreKey(material.signedPreKeyId, material.signedPreKeyRecord);
      final PreKeyRecord prekey = material.oneTimePreKeys.single;
      await protocol.storePreKey(prekey.id, prekey);
      final GeneratedKyberPreKey kyber = material.kyberLastResortPreKey!;
      await protocol.storeKyberPreKey(kyber.id, kyber.record, lastResort: true);
      server.bundles[name] = RemotePreKeyData(
        publicIdentityKey: base64Encode(material.publicIdentityKey),
        publicSignedPreKey: base64Encode(material.publicSignedPreKey),
        signedPreKeySignature: base64Encode(material.signedPreKeySignature),
        signedPreKeyId: material.signedPreKeyId,
        publicOneTimePreKey: base64Encode(prekey.getKeyPair().publicKey.serialize()),
        oneTimePreKeyId: prekey.id,
        publicKyberPreKey: base64Encode(kyber.publicKey),
        kyberPreKeyId: kyber.id,
        kyberPreKeySignature: base64Encode(kyber.signature),
      );
    }
    final Database content = sqlite3.open('${dir.path}/$name-content.db');
    content.execute('CREATE TABLE IF NOT EXISTS content (id TEXT PRIMARY KEY, body TEXT NOT NULL)');
    final LocalInbound inbound = LocalInbound();
    server.receivers[name] = inbound;
    server.content[name] = content;
    final EventStore events = await EventStoreSqlite.open(
      dbPath: '${dir.path}/$name-events.db',
      clock: const ExampleClock(),
      registry: registry,
    );
    final SecureMessenger messenger = await SecureMessengerFactory.create(
      appEventTypeRegistry: registry,
      inboundTransport: inbound,
      outboundTransport: HttpBatchOutboundTransport(
        config: HttpBatchOutboundTransportConfig(
          endpoint: server.endpoint,
          registry: registry,
          headersProvider: () => <String, String>{'x-example-sender': name},
        ),
      ),
      eventStore: events,
      protocolStore: protocol,
      fetchPreKeys: (String peer) async => server.bundles[peer]!,
      uploadPreKeys: (PreKeyBatchPayload batch) async {},
      config: SecureMessengerConfig(
        batchIntervalMs: 20,
        postQuantumEnabled: () => true,
        ackAfterDecode: () => true,
        awaitInboundCommit: (EventType type) => type == messageType,
        isDurableContent: (EventType type) => type == messageType,
        wasContentCommitted: (String id) async => content.select('SELECT id FROM content WHERE id = ?', <Object?>[id]).isNotEmpty,
      ),
    );
    final Endpoint endpoint = Endpoint(name, keys, protocol, events, content, inbound, messenger);
    endpoint.subscription = messenger.on(EventChannel.message).listen((Envelope envelope) {
      endpoint.commits = endpoint.commits.then((_) async {
        // A single SQLite INSERT atomically persists both event ID and content.
        content.execute('INSERT OR IGNORE INTO content (id, body) VALUES (?, ?)', <Object?>[envelope.id, jsonEncode(envelope.payload)]);
        endpoint.deliveries++;
        await messenger.confirmInboundCommitted(envelope.id);
      });
    });
    await messenger.start();
    return endpoint;
  }

  Future<void> close() async {
    await commits;
    await messenger.shutdown();
    await subscription?.cancel();
    messenger.dispose();
    await inbound.controller.close();
    events.close();
    await keys.close();
    content.dispose();
  }
}

Future<void> waitUntil(bool Function() done, LocalServer server) async {
  final Stopwatch timer = Stopwatch()..start();
  while (!done()) {
    if (server.failures.isNotEmpty) throw StateError('${server.failures}');
    if (timer.elapsed > const Duration(seconds: 15)) throw TimeoutException('Local delivery did not finish');
    await Future<void>.delayed(const Duration(milliseconds: 20));
  }
}

Future<void> main() async {
  final Directory dir = Directory.systemTemp.createTempSync('sdk-local-delivery-');
  final LocalServer server = LocalServer(await HttpServer.bind(InternetAddress.loopbackIPv4, 0))..start();
  final List<Endpoint> open = <Endpoint>[];
  try {
    final Endpoint alice = await Endpoint.open('alice', dir, server, fresh: true);
    open.add(alice);
    Endpoint bob = await Endpoint.open('bob', dir, server, fresh: true);
    open.add(bob);
    final IdentityKeyPair identity = await bob.protocol.getIdentityKeyPair();
    final String first = await alice.messenger.generateEventId();
    final Map<String, SendTicket> firstTickets = await alice.messenger.send(
      type: messageType,
      payload: <String, dynamic>{'text': 'synthetic-secret-1'},
      recipients: <String>['bob'],
      eventId: first,
    );
    await alice.messenger.flush();
    await waitUntil(() => server.acknowledged.contains(first) && firstTickets['bob']!.currentStatus == EventStatus.delivered, server);
    if (bob.content.select('SELECT * FROM content').length != 1 || bob.deliveries != 1) throw StateError('Duplicate delivered twice');

    await bob.close();
    open.remove(bob);
    bob = await Endpoint.open('bob', dir, server, fresh: false);
    open.add(bob);
    if (base64Encode((await bob.protocol.getIdentityKeyPair()).serialize()) != base64Encode(identity.serialize())) {
      throw StateError('Identity changed on restart');
    }
    bob.inbound.controller.add(server.captured.first);
    final String second = await bob.messenger.generateEventId();
    final Map<String, SendTicket> secondTickets = await bob.messenger.send(
      type: messageType,
      payload: <String, dynamic>{'text': 'synthetic-secret-2'},
      recipients: <String>['alice'],
      eventId: second,
    );
    await bob.messenger.flush();
    await waitUntil(() => server.acknowledged.contains(second) && secondTickets['alice']!.currentStatus == EventStatus.delivered, server);
    await Future<void>.delayed(const Duration(milliseconds: 200));
    if (bob.deliveries != 0 || bob.content.select('SELECT * FROM content').length != 1) throw StateError('Restart lost dedup state');
    if (alice.content.select('SELECT body FROM content').single['body'] != '{"text":"synthetic-secret-2"}') {
      throw StateError('Wrong decoded content');
    }
    if (server.failures.isNotEmpty) throw StateError('${server.failures}');
    stdout.writeln(
      'PASS: encrypted HTTP delivery, preserved event IDs, durable content before ACK, duplicate suppression, restart and reply using preserved identity/session.',
    );
  } finally {
    for (final Endpoint endpoint in open.reversed) {
      await endpoint.close();
    }
    await server.close();
    dir.deleteSync(recursive: true);
  }
}
