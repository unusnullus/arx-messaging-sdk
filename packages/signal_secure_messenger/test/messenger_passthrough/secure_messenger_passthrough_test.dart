import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart'
    show FileEncryptionResult, SecureChannelEvent, SecureChannelRefreshed, SecureChannelReset;
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/adapters/crypto_event_adapter.dart';
import 'package:signal_secure_messenger/src/adapters/crypto_payload_adapter.dart';
import 'package:signal_secure_messenger/src/adapters/crypto_prekey_adapter.dart';
import 'package:signal_secure_messenger/src/adapters/crypto_registration_adapter.dart';
import 'package:signal_secure_messenger/src/adapters/crypto_session_adapter.dart';
import 'package:signal_secure_messenger/src/adapters/file_encryption_service_impl.dart';
import 'package:signal_secure_messenger/src/adapters/signal_event_codec.dart';
import 'package:signal_secure_messenger/src/secure_messenger_impl.dart';

import '../fixtures/test_event_types.dart';

/// Records every call into every CommPipe pass-through method the
/// SecureMessenger facade is expected to forward. Each method captures
/// its arguments verbatim and returns a deterministic stub value so the
/// caller can assert both the forwarding (via the captured arg lists)
/// and the return propagation (via `expect(result, equals(...))`).
class _RecordingCommPipe implements CommPipe {
  // ── outbound ─────────────────────────────────────────────────
  final List<
    ({
      EventType type,
      Map<String, dynamic> payload,
      List<String> recipients,
      Map<String, dynamic> metadata,
      String? eventId,
      SendOptions options,
    })
  >
  sendCalls =
      <
        ({
          EventType type,
          Map<String, dynamic> payload,
          List<String> recipients,
          Map<String, dynamic> metadata,
          String? eventId,
          SendOptions options,
        })
      >[];
  int flushCount = 0;
  int generateEventIdCount = 0;
  String generateEventIdReturn = 'evt-stub';

  // ── inbound ──────────────────────────────────────────────────
  final List<({EventChannel channel, Set<EventType>? types})> onCalls = <({EventChannel channel, Set<EventType>? types})>[];
  final Map<EventChannel, StreamController<Envelope>> _onControllers = <EventChannel, StreamController<Envelope>>{};

  // ── status ───────────────────────────────────────────────────
  final List<String> getTicketIds = <String>[];
  final List<String> markDeliveredIds = <String>[];
  final StreamController<StatusChangeEvent> _statusController = StreamController<StatusChangeEvent>.broadcast();

  // ── connection ───────────────────────────────────────────────
  int waitForConnectionCount = 0;
  Duration? lastWaitTimeout;
  CommPipeConnectionState _state = CommPipeConnectionState.idle;
  final StreamController<CommPipeConnectionState> _stateController = StreamController<CommPipeConnectionState>.broadcast();

  void setState(CommPipeConnectionState state) {
    _state = state;
    _stateController.add(state);
  }

  StreamController<Envelope> controllerFor(EventChannel channel) =>
      _onControllers.putIfAbsent(channel, () => StreamController<Envelope>.broadcast());

  void emitStatus(StatusChangeEvent change) => _statusController.add(change);

  // ── pass-through impls ───────────────────────────────────────
  @override
  Future<Map<String, SendTicket>> send({
    required EventType type,
    required Map<String, dynamic> payload,
    required List<String> recipients,
    Map<String, dynamic> metadata = const <String, dynamic>{},
    String? eventId,
    SendOptions options = SendOptions.defaults,
  }) async {
    sendCalls.add((type: type, payload: payload, recipients: recipients, metadata: metadata, eventId: eventId, options: options));
    return <String, SendTicket>{for (final String r in recipients) r: SendTicket(eventId: eventId ?? 'evt-stub')};
  }

  @override
  Future<void> flush() async {
    flushCount++;
  }

  @override
  Future<String> generateEventId() async {
    generateEventIdCount++;
    return generateEventIdReturn;
  }

  @override
  Stream<Envelope> on(EventChannel channel, {Set<EventType>? types}) {
    onCalls.add((channel: channel, types: types));
    final Stream<Envelope> base = controllerFor(channel).stream;
    if (types == null || types.isEmpty) return base;
    return base.where((Envelope e) => types.contains(e.type));
  }

  @override
  SendTicket? getTicket(String eventId) {
    getTicketIds.add(eventId);
    return SendTicket(eventId: eventId);
  }

  @override
  void markDelivered(String eventId, {String? recipientAddr}) {
    markDeliveredIds.add(eventId);
  }

  @override
  Stream<StatusChangeEvent> onStatusChange() => _statusController.stream;

  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) async {
    waitForConnectionCount++;
    lastWaitTimeout = timeout;
  }

  @override
  CommPipeConnectionState get connectionState => _state;

  @override
  Stream<CommPipeConnectionState> onConnectionState() => _stateController.stream;

  @override
  Future<void> start() async {}

  @override
  void stop() {}

  @override
  Future<CommPipeSuspendOutcome> quiesceForSuspend({
    bool stopTransports = true,
    bool haltInboundPass = false,
    Duration drainTimeout = const Duration(seconds: 2),
  }) async {
    return const CommPipeSuspendOutcome(drained: true, checkpointed: true, elapsedMs: 0);
  }

  @override
  Future<void> resumeFromSuspend() async {}

  @override
  Future<void> reclaimWal({bool truncate = false}) async {}

  @override
  Future<void> shutdown({Duration grace = OutboundPipe.kDefaultShutdownGrace}) async {}

  @override
  void dispose() {
    for (final StreamController<Envelope> c in _onControllers.values) {
      c.close();
    }
    _statusController.close();
    _stateController.close();
  }

  @override
  Future<void> clearStore() async {}

  @override
  dynamic noSuchMethod(Invocation invocation) => null;
}

class _StubKeyManager implements CryptoKeyManager {
  @override
  Future<PreKeyBatchPayload> generatePreKeyBatch({int count = 100}) async => const PreKeyBatchPayload(preKeys: <OneTimePreKeyEntry>[]);

  @override
  dynamic noSuchMethod(Invocation invocation) => throw UnimplementedError();
}

/// Records every payload-adapter call so we can assert
/// `encryptPayload` / `decryptPayload` forward correctly.
class _RecordingPayloadAdapter implements CryptoPayloadAdapter {
  final List<({String peerId, Uint8List plaintext})> encryptCalls = <({String peerId, Uint8List plaintext})>[];
  final List<({String senderId, Uint8List ciphertext})> decryptCalls = <({String senderId, Uint8List ciphertext})>[];
  final List<({Map<String, dynamic> payload, String groupId, String selfId})> encodeGroupCalls =
      <({Map<String, dynamic> payload, String groupId, String selfId})>[];
  Uint8List encryptReturn = Uint8List.fromList(<int>[1, 2, 3]);
  Uint8List decryptReturn = Uint8List.fromList(<int>[4, 5, 6]);
  String encodeGroupReturn = 'group-blob-stub';

  @override
  Future<Uint8List> encryptPayload(String peerId, Uint8List plaintext) async {
    encryptCalls.add((peerId: peerId, plaintext: plaintext));
    return encryptReturn;
  }

  @override
  Future<Uint8List> decryptPayload(String senderId, Uint8List ciphertext) async {
    decryptCalls.add((senderId: senderId, ciphertext: ciphertext));
    return decryptReturn;
  }

  @override
  Future<String> encodeGroupMessage(Map<String, dynamic> payload, {required String groupId, required String selfId}) async {
    encodeGroupCalls.add((payload: payload, groupId: groupId, selfId: selfId));
    return encodeGroupReturn;
  }
}

/// Records the only crypto-session-adapter method the impl forwards.
class _RecordingSessionAdapter implements CryptoSessionAdapter {
  final List<String> peerRestoredIds = <String>[];

  @override
  Future<void> onPeerRestored(String peerId) async {
    peerRestoredIds.add(peerId);
  }

  @override
  dynamic noSuchMethod(Invocation invocation) => null;
}

/// Records the only file-encryption-impl methods the facade forwards.
class _RecordingFileEncryption implements FileEncryptionServiceImpl {
  final List<({File file, String messageId})> encryptCalls = <({File file, String messageId})>[];
  final List<({File encryptedFile, String outputPath, String fileEncryptionKey})> decryptCalls =
      <({File encryptedFile, String outputPath, String fileEncryptionKey})>[];

  @override
  Future<FileEncryptionResult> encryptFile({required File file, required String messageId}) async {
    encryptCalls.add((file: file, messageId: messageId));
    return FileEncryptionResult(encryptedFile: File('${file.path}.enc'), fileEncryptionKey: 'opaque-$messageId');
  }

  @override
  Future<File> decryptFile({required File encryptedFile, required String outputPath, required String fileEncryptionKey}) async {
    decryptCalls.add((encryptedFile: encryptedFile, outputPath: outputPath, fileEncryptionKey: fileEncryptionKey));
    return File(outputPath);
  }

  @override
  dynamic noSuchMethod(Invocation invocation) => null;
}

/// Records the only registration-adapter methods the facade forwards.
class _RecordingRegistrationAdapter implements CryptoRegistrationAdapter {
  int generateCount = 0;
  String? lastConfirmedAddress;

  @override
  Future<Map<String, dynamic>> generateRegistrationFields() async {
    generateCount++;
    return <String, dynamic>{'id': generateCount};
  }

  @override
  Future<void> onRegistrationConfirmed(String address) async {
    lastConfirmedAddress = address;
  }

  @override
  dynamic noSuchMethod(Invocation invocation) => null;
}

class _RecordingCryptoEventStream implements CryptoEventStream {
  final StreamController<CryptoEvent> _controller = StreamController<CryptoEvent>.broadcast();

  @override
  Stream<CryptoEvent> get events => _controller.stream;

  void emit(CryptoEvent e) => _controller.add(e);
  void dispose() => _controller.close();
}

void main() {
  late _RecordingCommPipe pipe;
  late _RecordingPayloadAdapter payload;
  late _RecordingSessionAdapter session;
  late _RecordingFileEncryption fileEncryption;
  late _RecordingRegistrationAdapter registration;
  late _RecordingCryptoEventStream cryptoStream;
  late SecureMessengerImpl messenger;

  setUp(() {
    pipe = _RecordingCommPipe();
    payload = _RecordingPayloadAdapter();
    session = _RecordingSessionAdapter();
    fileEncryption = _RecordingFileEncryption();
    registration = _RecordingRegistrationAdapter();
    cryptoStream = _RecordingCryptoEventStream();

    messenger = SecureMessengerImpl(
      commPipe: pipe,
      registration: registration,
      preKeys: CryptoPreKeyAdapter(keyManager: _StubKeyManager(), uploadPreKeys: (PreKeyBatchPayload _) async {}),
      session: session,
      events: CryptoEventAdapter(cryptoEventStream: cryptoStream),
      payload: payload,
      fileEncryption: fileEncryption,
    );
  });

  tearDown(() {
    cryptoStream.dispose();
    messenger.dispose();
  });

  group('SecureMessengerImpl pass-through methods', () {
    test('send forwards type, payload, recipients, metadata, eventId, options', () async {
      await messenger.send(
        type: TestEventTypes.directMessage,
        payload: const <String, dynamic>{'k': 'v'},
        recipients: const <String>['reg-a', 'reg-b'],
        metadata: const <String, dynamic>{'chatId': 'c1'},
        eventId: 'fixed-id',
        options: const SendOptions(priority: Priority.high),
      );

      expect(pipe.sendCalls, hasLength(1));
      expect(pipe.sendCalls.first.type, equals(TestEventTypes.directMessage));
      expect(pipe.sendCalls.first.payload, equals(<String, dynamic>{'k': 'v'}));
      expect(pipe.sendCalls.first.recipients, equals(<String>['reg-a', 'reg-b']));
      expect(pipe.sendCalls.first.metadata, equals(<String, dynamic>{'chatId': 'c1'}));
      expect(pipe.sendCalls.first.eventId, equals('fixed-id'));
      expect(pipe.sendCalls.first.options.priority, equals(Priority.high));
    });

    test('sendGroupMessage encodes ONCE and forwards the same blob to every recipient', () async {
      payload.encodeGroupReturn = 'framed-blob';
      const EventType groupMessageType = EventType('group_message', EventChannel.message, encrypt: false);

      await messenger.sendGroupMessage(
        type: groupMessageType,
        payload: const <String, dynamic>{'text': 'hi'},
        groupId: 'g1',
        selfId: 'self-reg',
        recipients: const <String>['reg-a', 'reg-b', 'reg-c'],
        metadata: const <String, dynamic>{'chatId': 'g1'},
      );

      // The group cipher runs exactly once — the whole point of Sender Keys.
      expect(payload.encodeGroupCalls, hasLength(1));
      expect(payload.encodeGroupCalls.first.groupId, equals('g1'));
      expect(payload.encodeGroupCalls.first.selfId, equals('self-reg'));

      // A single send carries the SAME pre-framed blob to all recipients.
      expect(pipe.sendCalls, hasLength(1));
      expect(pipe.sendCalls.first.type, equals(groupMessageType));
      expect(pipe.sendCalls.first.recipients, equals(<String>['reg-a', 'reg-b', 'reg-c']));
      expect(pipe.sendCalls.first.payload[SignalEventCodec.groupBlobPayloadKey], equals('framed-blob'));
      // PRD-154 — sendGroupMessage tags the wire event as Sender-Key encrypted.
      expect(pipe.sendCalls.first.metadata, equals(<String, dynamic>{'chatId': 'g1', 'encryptionType': 'sk'}));
    });

    test('flush forwards once per call', () async {
      await messenger.flush();
      await messenger.flush();
      expect(pipe.flushCount, equals(2));
    });

    test('generateEventId forwards and returns the underlying id', () async {
      pipe.generateEventIdReturn = 'pipe-generated-id';
      final String id = await messenger.generateEventId();
      expect(id, equals('pipe-generated-id'));
      expect(pipe.generateEventIdCount, equals(1));
    });

    test('on forwards channel + types and propagates the underlying stream', () async {
      final List<Envelope> received = <Envelope>[];
      final StreamSubscription<Envelope> sub = messenger
          .on(EventChannel.message, types: <EventType>{TestEventTypes.directMessage})
          .listen(received.add);

      pipe
          .controllerFor(EventChannel.message)
          .add(Envelope(id: 'e-1', type: TestEventTypes.directMessage, payload: const <String, dynamic>{}, timestamp: 1));
      await Future<void>.delayed(Duration.zero);

      expect(pipe.onCalls.first.channel, equals(EventChannel.message));
      expect(pipe.onCalls.first.types, equals(<EventType>{TestEventTypes.directMessage}));
      expect(received, hasLength(1));
      expect(received.first.id, equals('e-1'));

      await sub.cancel();
    });

    test('encryptPayload forwards peerId + plaintext to the payload adapter and returns its result', () async {
      payload.encryptReturn = Uint8List.fromList(<int>[9, 9, 9]);
      final Uint8List result = await messenger.encryptPayload('peer-x', Uint8List.fromList(<int>[1, 2]));

      expect(payload.encryptCalls, hasLength(1));
      expect(payload.encryptCalls.first.peerId, equals('peer-x'));
      expect(payload.encryptCalls.first.plaintext, equals(<int>[1, 2]));
      expect(result, equals(<int>[9, 9, 9]));
    });

    test('decryptPayload forwards senderId + ciphertext to the payload adapter and returns its result', () async {
      payload.decryptReturn = Uint8List.fromList(<int>[7]);
      final Uint8List result = await messenger.decryptPayload('peer-y', Uint8List.fromList(<int>[4]));

      expect(payload.decryptCalls.first.senderId, equals('peer-y'));
      expect(payload.decryptCalls.first.ciphertext, equals(<int>[4]));
      expect(result, equals(<int>[7]));
    });

    test('onStatusChange forwards the underlying stream', () async {
      final List<StatusChangeEvent> received = <StatusChangeEvent>[];
      final StreamSubscription<StatusChangeEvent> sub = messenger.onStatusChange().listen(received.add);

      pipe.emitStatus(const StatusChangeEvent(groupId: 'g-1', eventId: 'e-1', recipientAddr: 'r-1', status: EventStatus.delivered));
      await Future<void>.delayed(Duration.zero);

      expect(received, hasLength(1));
      expect(received.first.eventId, equals('e-1'));
      await sub.cancel();
    });

    test('getTicket forwards the eventId and propagates the result', () {
      final SendTicket? ticket = messenger.getTicket('look-me-up');
      expect(pipe.getTicketIds, equals(<String>['look-me-up']));
      expect(ticket?.eventId, equals('look-me-up'));
    });

    test('markDelivered forwards the eventId', () {
      messenger.markDelivered('e-deliver-1');
      messenger.markDelivered('e-deliver-2');
      expect(pipe.markDeliveredIds, equals(<String>['e-deliver-1', 'e-deliver-2']));
    });

    test('waitForConnection forwards the timeout', () async {
      await messenger.waitForConnection(timeout: const Duration(seconds: 3));
      expect(pipe.waitForConnectionCount, equals(1));
      expect(pipe.lastWaitTimeout, equals(const Duration(seconds: 3)));
    });

    test('waitForConnection uses default timeout when omitted', () async {
      await messenger.waitForConnection();
      expect(pipe.lastWaitTimeout, equals(const Duration(seconds: 10)));
    });

    test('connectionState getter returns the underlying state', () {
      expect(messenger.connectionState, equals(CommPipeConnectionState.idle));
      pipe.setState(CommPipeConnectionState.connected);
      expect(messenger.connectionState, equals(CommPipeConnectionState.connected));
    });

    test('onConnectionState forwards transitions from the underlying pipe', () async {
      final List<CommPipeConnectionState> states = <CommPipeConnectionState>[];
      final StreamSubscription<CommPipeConnectionState> sub = messenger.onConnectionState().listen(states.add);

      pipe.setState(CommPipeConnectionState.connecting);
      pipe.setState(CommPipeConnectionState.connected);
      await Future<void>.delayed(Duration.zero);

      expect(states, equals(<CommPipeConnectionState>[CommPipeConnectionState.connecting, CommPipeConnectionState.connected]));
      await sub.cancel();
    });

    test('generateRegistrationFields forwards to the registration adapter', () async {
      final Map<String, dynamic> fields = await messenger.generateRegistrationFields();
      expect(registration.generateCount, equals(1));
      expect(fields, equals(<String, dynamic>{'id': 1}));
    });

    test('onRegistrationConfirmed forwards the address', () async {
      await messenger.onRegistrationConfirmed('addr-zzz');
      expect(registration.lastConfirmedAddress, equals('addr-zzz'));
    });

    test('onPeerRestored forwards to the session adapter', () async {
      await messenger.onPeerRestored('alice');
      await messenger.onPeerRestored('bob');
      expect(session.peerRestoredIds, equals(<String>['alice', 'bob']));
    });

    test('encryptFile forwards file + messageId to the file encryption adapter', () async {
      final File file = File('/tmp/x.bin');
      final FileEncryptionResult result = await messenger.encryptFile(file: file, messageId: 'm-99');

      expect(fileEncryption.encryptCalls, hasLength(1));
      expect(fileEncryption.encryptCalls.first.file.path, equals('/tmp/x.bin'));
      expect(fileEncryption.encryptCalls.first.messageId, equals('m-99'));
      expect(result.fileEncryptionKey, equals('opaque-m-99'));
    });

    test('decryptFile forwards encryptedFile + outputPath + fileEncryptionKey', () async {
      final File enc = File('/tmp/x.enc');
      final File out = await messenger.decryptFile(encryptedFile: enc, outputPath: '/tmp/out.bin', fileEncryptionKey: 'opaque-key');

      expect(fileEncryption.decryptCalls, hasLength(1));
      expect(fileEncryption.decryptCalls.first.encryptedFile.path, equals('/tmp/x.enc'));
      expect(fileEncryption.decryptCalls.first.outputPath, equals('/tmp/out.bin'));
      expect(fileEncryption.decryptCalls.first.fileEncryptionKey, equals('opaque-key'));
      expect(out.path, equals('/tmp/out.bin'));
    });

    test('onSecureChannelEvent forwards translated events from the crypto event stream', () async {
      final List<SecureChannelEvent> received = <SecureChannelEvent>[];
      final StreamSubscription<SecureChannelEvent> sub = messenger.onSecureChannelEvent().listen(received.add);

      cryptoStream.emit(const PeerSecureChannelRefreshed('alice'));
      cryptoStream.emit(const PeerSecureChannelReset('bob'));
      await Future<void>.delayed(Duration.zero);

      expect(received, hasLength(2));
      expect(received[0], isA<SecureChannelRefreshed>());
      expect(received[0].peerId, equals('alice'));
      expect(received[1], isA<SecureChannelReset>());
      expect(received[1].peerId, equals('bob'));

      await sub.cancel();
    });
  });
}
