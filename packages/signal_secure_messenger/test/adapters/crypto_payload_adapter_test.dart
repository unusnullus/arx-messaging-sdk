import 'dart:typed_data';

// ignore: depend_on_referenced_packages
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/adapters/crypto_payload_adapter.dart';

/// Records every call into the only two `SignalCodec` methods the
/// adapter forwards to. Subclasses the real `SignalCodec` so the
/// adapter sees the same nominal type signal_secure_messenger wires up
/// in production.
class _RecordingSignalCodec extends SignalCodec {
  final List<({Uint8List plaintext, String recipientId})> encryptCalls = <({Uint8List plaintext, String recipientId})>[];
  final List<({Uint8List ciphertext, String senderId})> decryptCalls = <({Uint8List ciphertext, String senderId})>[];

  /// Canned return for every `encryptRawBytes`. Lets the test assert the
  /// adapter forwards the codec's return value unchanged.
  Uint8List encryptReturn = Uint8List.fromList(<int>[0xAA, 0xBB]);

  /// Canned return for every `decryptRawBytes`.
  Uint8List decryptReturn = Uint8List.fromList(<int>[0xCC, 0xDD]);

  _RecordingSignalCodec._({
    required super.encryptionService,
    required super.decryptionService,
    required super.compressionService,
    required super.preKeyProvider,
    required super.encryptionPolicy,
    required super.eventSink,
    required super.sessionService,
  });

  /// Builds a recording codec on top of an in-memory protocol store. The
  /// encrypt/decrypt overrides bypass the underlying services entirely
  /// — this test pins the adapter contract, not the codec internals.
  factory _RecordingSignalCodec.build() {
    final InMemoryProtocolStore store = InMemoryProtocolStore(
      identityKeyPair: generateIdentityKeyPair(),
      localAddressId: generateRegistrationId(false),
    );
    final SignalCryptoEventStreamImpl events = SignalCryptoEventStreamImpl();
    return _RecordingSignalCodec._(
      encryptionService: SignalEncryptionService(protocolStore: store),
      decryptionService: SignalDecryptionService(protocolStore: store, eventSink: events),
      compressionService: CompressionService(),
      preKeyProvider: _UnusedPreKeyProvider(),
      encryptionPolicy: const EncryptionPolicy(plaintextEventTypes: <String>{}),
      eventSink: events,
      sessionService: SignalSessionService(protocolStore: store),
    );
  }

  @override
  Future<Uint8List> encryptRawBytes(Uint8List plaintext, {required String recipientId}) async {
    encryptCalls.add((plaintext: plaintext, recipientId: recipientId));
    return encryptReturn;
  }

  @override
  Future<Uint8List> decryptRawBytes(Uint8List ciphertext, {required String senderId}) async {
    decryptCalls.add((ciphertext: ciphertext, senderId: senderId));
    return decryptReturn;
  }
}

class _UnusedPreKeyProvider implements PreKeyProvider {
  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    throw UnimplementedError('CryptoPayloadAdapter delegation tests bypass session establishment');
  }
}

void main() {
  late _RecordingSignalCodec codec;
  late CryptoPayloadAdapter adapter;

  setUp(() {
    codec = _RecordingSignalCodec.build();
    adapter = CryptoPayloadAdapter(codec: codec);
  });

  group('CryptoPayloadAdapter', () {
    test('encryptPayload forwards plaintext + recipientId to codec.encryptRawBytes', () async {
      final Uint8List plaintext = Uint8List.fromList(<int>[1, 2, 3, 4, 5]);

      await adapter.encryptPayload('bob', plaintext);

      expect(codec.encryptCalls, hasLength(1));
      // identical(...) — the adapter must not copy / re-wrap the buffer.
      expect(identical(codec.encryptCalls.first.plaintext, plaintext), isTrue);
      expect(codec.encryptCalls.first.recipientId, equals('bob'));
    });

    test('encryptPayload returns the codec result unchanged', () async {
      codec.encryptReturn = Uint8List.fromList(<int>[0xDE, 0xAD, 0xBE, 0xEF]);

      final Uint8List result = await adapter.encryptPayload('bob', Uint8List(1));

      expect(result, equals(<int>[0xDE, 0xAD, 0xBE, 0xEF]));
    });

    test('decryptPayload forwards ciphertext + senderId to codec.decryptRawBytes', () async {
      final Uint8List ciphertext = Uint8List.fromList(<int>[9, 8, 7]);

      await adapter.decryptPayload('alice', ciphertext);

      expect(codec.decryptCalls, hasLength(1));
      expect(identical(codec.decryptCalls.first.ciphertext, ciphertext), isTrue);
      expect(codec.decryptCalls.first.senderId, equals('alice'));
    });

    test('decryptPayload returns the codec result unchanged', () async {
      codec.decryptReturn = Uint8List.fromList(<int>[0x42, 0x42]);

      final Uint8List result = await adapter.decryptPayload('alice', Uint8List(0));

      expect(result, equals(<int>[0x42, 0x42]));
    });

    test('multiple calls accumulate in order on the codec', () async {
      await adapter.encryptPayload('peer-1', Uint8List.fromList(<int>[1]));
      await adapter.encryptPayload('peer-2', Uint8List.fromList(<int>[2]));
      await adapter.encryptPayload('peer-3', Uint8List.fromList(<int>[3]));

      expect(
        codec.encryptCalls.map((({Uint8List plaintext, String recipientId}) c) => c.recipientId).toList(),
        equals(<String>['peer-1', 'peer-2', 'peer-3']),
      );
    });

    test('errors thrown by the codec propagate through the adapter', () async {
      final _ThrowingSignalCodec throwing = _ThrowingSignalCodec.build();
      final CryptoPayloadAdapter throwingAdapter = CryptoPayloadAdapter(codec: throwing);

      await expectLater(throwingAdapter.encryptPayload('bob', Uint8List(1)), throwsA(isA<StateError>()));
      await expectLater(throwingAdapter.decryptPayload('alice', Uint8List(1)), throwsA(isA<StateError>()));
    });
  });
}

class _ThrowingSignalCodec extends SignalCodec {
  _ThrowingSignalCodec._({
    required super.encryptionService,
    required super.decryptionService,
    required super.compressionService,
    required super.preKeyProvider,
    required super.encryptionPolicy,
    required super.eventSink,
    required super.sessionService,
  });

  factory _ThrowingSignalCodec.build() {
    final InMemoryProtocolStore store = InMemoryProtocolStore(
      identityKeyPair: generateIdentityKeyPair(),
      localAddressId: generateRegistrationId(false),
    );
    final SignalCryptoEventStreamImpl events = SignalCryptoEventStreamImpl();
    return _ThrowingSignalCodec._(
      encryptionService: SignalEncryptionService(protocolStore: store),
      decryptionService: SignalDecryptionService(protocolStore: store, eventSink: events),
      compressionService: CompressionService(),
      preKeyProvider: _UnusedPreKeyProvider(),
      encryptionPolicy: const EncryptionPolicy(plaintextEventTypes: <String>{}),
      eventSink: events,
      sessionService: SignalSessionService(protocolStore: store),
    );
  }

  @override
  Future<Uint8List> encryptRawBytes(Uint8List plaintext, {required String recipientId}) async {
    throw StateError('encryptRawBytes blew up');
  }

  @override
  Future<Uint8List> decryptRawBytes(Uint8List ciphertext, {required String senderId}) async {
    throw StateError('decryptRawBytes blew up');
  }
}
