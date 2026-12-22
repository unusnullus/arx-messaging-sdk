// ignore: depend_on_referenced_packages
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/signal_crypto_codec.dart';
import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/adapters/crypto_session_adapter.dart';

/// `SignalCodec` subclass that records every `resetPeerSession` call
/// without touching the underlying session store. This lets us exercise
/// the real `CryptoSessionAdapter` instead of a parallel shim.
class _RecordingSignalCodec extends SignalCodec {
  final List<String> resetCalls = <String>[];

  _RecordingSignalCodec._({
    required super.encryptionService,
    required super.decryptionService,
    required super.compressionService,
    required super.preKeyProvider,
    required super.encryptionPolicy,
    required super.eventSink,
    required super.sessionService,
  });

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
  Future<void> resetPeerSession(String peerId) async {
    resetCalls.add(peerId);
  }
}

class _UnusedPreKeyProvider implements PreKeyProvider {
  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    throw UnimplementedError('CryptoSessionAdapter unit tests do not exercise pre-key fetch');
  }
}

void main() {
  setUpAll(ensureSignalRustLoaded);
  group('CryptoSessionAdapter', () {
    test('onPeerRestored delegates to codec.resetPeerSession with the same peerId', () async {
      final _RecordingSignalCodec codec = _RecordingSignalCodec.build();
      final CryptoSessionAdapter adapter = CryptoSessionAdapter(codec: codec);

      await adapter.onPeerRestored('alice');

      expect(codec.resetCalls, equals(<String>['alice']));
    });

    test('multiple onPeerRestored calls preserve order on the codec', () async {
      final _RecordingSignalCodec codec = _RecordingSignalCodec.build();
      final CryptoSessionAdapter adapter = CryptoSessionAdapter(codec: codec);

      await adapter.onPeerRestored('peer-1');
      await adapter.onPeerRestored('peer-2');
      await adapter.onPeerRestored('peer-3');

      expect(codec.resetCalls, equals(<String>['peer-1', 'peer-2', 'peer-3']));
    });

    test('emits an info log line when an onLog callback is wired', () async {
      final _RecordingSignalCodec codec = _RecordingSignalCodec.build();
      final List<({LogLevel level, String message})> captured = <({LogLevel level, String message})>[];
      final CryptoSessionAdapter adapter = CryptoSessionAdapter(
        codec: codec,
        onLog: (LogLevel level, String message) => captured.add((level: level, message: message)),
      );

      await adapter.onPeerRestored('alice');

      final Iterable<({LogLevel level, String message})> info = captured.where(
        (({LogLevel level, String message}) c) => c.level == LogLevel.info && c.message.contains('CryptoSessionAdapter.onPeerRestored'),
      );
      expect(info, hasLength(1));
      expect(codec.resetCalls, <String>['alice']);
      expect(captured.toString(), isNot(contains('alice')));
    });

    test('emits no log line when no onLog callback is wired', () async {
      final _RecordingSignalCodec codec = _RecordingSignalCodec.build();
      final CryptoSessionAdapter adapter = CryptoSessionAdapter(codec: codec);

      // Just asserts the call still completes — no assertion possible
      // on what was/wasn't logged when no sink is wired.
      await adapter.onPeerRestored('peer');
      expect(codec.resetCalls, equals(<String>['peer']));
    });
  });
}
