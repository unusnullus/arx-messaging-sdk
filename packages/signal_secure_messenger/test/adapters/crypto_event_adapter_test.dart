import 'dart:async';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/adapters/crypto_event_adapter.dart';

class _FakeCryptoEventStream implements CryptoEventStream {
  final StreamController<CryptoEvent> _controller = StreamController<CryptoEvent>.broadcast();

  @override
  Stream<CryptoEvent> get events => _controller.stream;

  void emit(CryptoEvent event) => _controller.add(event);

  void dispose() => _controller.close();
}

void main() {
  late _FakeCryptoEventStream cryptoStream;
  late CryptoEventAdapter adapter;

  setUp(() {
    cryptoStream = _FakeCryptoEventStream();
    adapter = CryptoEventAdapter(cryptoEventStream: cryptoStream);
  });

  tearDown(() => cryptoStream.dispose());

  group('CryptoEventAdapter', () {
    test('maps PeerSecureChannelRefreshed to SecureChannelRefreshed', () async {
      final List<SecureChannelEvent> events = <SecureChannelEvent>[];
      adapter.onSecureChannelEvent().listen(events.add);

      cryptoStream.emit(const PeerSecureChannelRefreshed('alice'));
      await Future<void>.delayed(Duration.zero);

      expect(events, hasLength(1));
      expect(events.first, isA<SecureChannelRefreshed>());
      expect(events.first.peerId, equals('alice'));
    });

    test('maps PeerSecureChannelReset to SecureChannelReset', () async {
      final List<SecureChannelEvent> events = <SecureChannelEvent>[];
      adapter.onSecureChannelEvent().listen(events.add);

      cryptoStream.emit(const PeerSecureChannelReset('bob'));
      await Future<void>.delayed(Duration.zero);

      expect(events, hasLength(1));
      expect(events.first, isA<SecureChannelReset>());
      expect(events.first.peerId, equals('bob'));
    });

    test('maps PeerSecureChannelDecryptFailed to SecureChannelDecryptFailed', () async {
      final List<SecureChannelEvent> events = <SecureChannelEvent>[];
      adapter.onSecureChannelEvent().listen(events.add);

      cryptoStream.emit(const PeerSecureChannelDecryptFailed('peer-heal'));
      await Future<void>.delayed(Duration.zero);

      expect(events, hasLength(1));
      expect(events.first, isA<SecureChannelDecryptFailed>());
      expect(events.first.peerId, equals('peer-heal'));
    });

    // PRD-235B Phase A — the decrypt-failure kind name is carried through so the
    // host can record `inbound_decrypt_fail{kind}` without importing the enum.
    test('carries the decrypt-failure kind name onto SecureChannelDecryptFailed', () async {
      final List<SecureChannelEvent> events = <SecureChannelEvent>[];
      adapter.onSecureChannelEvent().listen(events.add);

      cryptoStream.emit(const PeerSecureChannelDecryptFailed('peer-x', kind: DecryptFailureKind.noSession));
      await Future<void>.delayed(Duration.zero);

      expect(events, hasLength(1));
      expect((events.first as SecureChannelDecryptFailed).kind, equals('noSession'));
    });

    test('preserves peerId across multiple events', () async {
      final List<SecureChannelEvent> events = <SecureChannelEvent>[];
      adapter.onSecureChannelEvent().listen(events.add);

      cryptoStream.emit(const PeerSecureChannelRefreshed('peer-1'));
      cryptoStream.emit(const PeerSecureChannelReset('peer-2'));
      cryptoStream.emit(const PeerSecureChannelRefreshed('peer-3'));
      await Future<void>.delayed(Duration.zero);

      expect(events, hasLength(3));
      expect(events[0].peerId, equals('peer-1'));
      expect(events[1].peerId, equals('peer-2'));
      expect(events[2].peerId, equals('peer-3'));
    });
  });
}
