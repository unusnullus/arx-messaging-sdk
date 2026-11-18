import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

void main() {
  group('barrel export resolution', () {
    test('SecureMessenger interface is exported', () {
      // ignore: unnecessary_type_check
      expect(SecureMessenger, isA<Type>());
    });

    test('SecureMessengerFactory is exported', () {
      expect(SecureMessengerFactory, isA<Type>());
    });

    test('FileEncryptionResult is exported', () {
      expect(FileEncryptionResult, isA<Type>());
    });

    test('SecureChannelEvent subtypes are exported', () {
      expect(SecureChannelRefreshed, isA<Type>());
      expect(SecureChannelReset, isA<Type>());
    });

    test('SecureMessengerConfig is exported', () {
      const SecureMessengerConfig config = SecureMessengerConfig();
      expect(config.batchIntervalMs, 500);
      expect(config.batchMaxSize, 100);
      expect(config.connectionTimeout, const Duration(seconds: 10));
    });

    test('re-exported comm_pipe types resolve', () {
      expect(Envelope, isA<Type>());
      expect(EventType, isA<Type>());
      expect(EventChannel, isA<Type>());
      expect(SendTicket, isA<Type>());
      expect(EventStatus, isA<Type>());
      expect(StatusChangeEvent, isA<Type>());
      expect(CommPipeConnectionState, isA<Type>());
    });

    // B8 (PRD-SSM-01) — pin every barrel re-export so a regression at
    // the package boundary fails the suite at the earliest opportunity.
    test('SecureMessengerDI is exported', () {
      expect(SecureMessengerDI, isA<Type>());
    });

    test('SignalEventTypes is exported', () {
      expect(SignalEventTypes, isA<Type>());
    });

    test('logging configuration types are exported', () {
      expect(ComponentLogConfig, isA<Type>());
      expect(SecureMessengerLogConfig, isA<Type>());
      expect(LogLevel, isA<Type>());
      expect(LogFn, isA<Type>());
    });

    test('console log helpers are exported and callable', () {
      // defaultConsoleLogConfig is a top-level function; calling it must
      // succeed at the barrel boundary.
      final SecureMessengerLogConfig config = defaultConsoleLogConfig();
      expect(config, isA<SecureMessengerLogConfig>());
      // stdoutWritelnLong is a top-level function; existence pinned by
      // a no-throw call.
      expect(() => stdoutWritelnLong('hello from scaffold'), returnsNormally);
    });

    test('crypto facade re-exports resolve', () {
      expect(SignalProtocolStore, isA<Type>());
      expect(EncryptionPolicy, isA<Type>());
    });

    test('persistence re-exports for one-time migration resolve', () {
      expect(SignalKeyDatabase, isA<Type>());
      expect(CypherKeyDao, isA<Type>());
      expect(CypherKeyEntity, isA<Type>());
      expect(CypherKeyType, isA<Type>());
    });

    test('comm_pipe DI / transport types resolve', () {
      expect(BatchResult, isA<Type>());
      expect(EventAck, isA<Type>());
      expect(EventSource, isA<Type>());
      expect(EventStore, isA<Type>());
      expect(EventStoreSqlite, isA<Type>());
      expect(EventTypeRegistry, isA<Type>());
      expect(HttpBatchOutboundTransport, isA<Type>());
      expect(HttpBatchOutboundTransportConfig, isA<Type>());
      expect(HttpBatchPostResponse, isA<Type>());
      expect(InboundEntry, isA<Type>());
      expect(InboundEntryStatus, isA<Type>());
      expect(InboundTransport, isA<Type>());
      expect(OutboundEntry, isA<Type>());
      expect(OutboundEnvelope, isA<Type>());
      expect(OutboundPipe, isA<Type>());
      expect(OutboundTransport, isA<Type>());
      expect(Priority, isA<Type>());
      expect(RawInboundEvent, isA<Type>());
      expect(RecipientResult, isA<Type>());
      expect(SendOptions, isA<Type>());
    });

    test('opaque DTOs for DI callbacks resolve', () {
      expect(RemotePreKeyData, isA<Type>());
      expect(PreKeyBatchPayload, isA<Type>());
      expect(OneTimePreKeyEntry, isA<Type>());
    });
  });
}
