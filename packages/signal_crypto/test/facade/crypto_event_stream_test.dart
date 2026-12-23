import 'dart:async';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/src/facade_impl/signal_crypto_event_stream.dart';
import 'package:test/test.dart';

void main() {
  group('SignalCryptoEventStreamImpl', () {
    late SignalCryptoEventStreamImpl streamImpl;

    setUp(() {
      streamImpl = SignalCryptoEventStreamImpl();
    });

    tearDown(() {
      streamImpl.dispose();
    });

    test('emits PeerSecureChannelRefreshed via sink', () async {
      final Future<CryptoEvent> eventFuture = streamImpl.events.first;

      streamImpl.add(const PeerSecureChannelRefreshed('peer-123'));

      final CryptoEvent event = await eventFuture;
      expect(event, isA<PeerSecureChannelRefreshed>());
      expect((event as PeerSecureChannelRefreshed).peerId, equals('peer-123'));
    });

    test('emits PeerSecureChannelReset via sink', () async {
      final Future<CryptoEvent> eventFuture = streamImpl.events.first;

      streamImpl.add(const PeerSecureChannelReset('peer-456'));

      final CryptoEvent event = await eventFuture;
      expect(event, isA<PeerSecureChannelReset>());
      expect((event as PeerSecureChannelReset).peerId, equals('peer-456'));
    });

    test('multiple listeners receive the same event (broadcast)', () async {
      final Completer<CryptoEvent> listener1 = Completer<CryptoEvent>();
      final Completer<CryptoEvent> listener2 = Completer<CryptoEvent>();

      streamImpl.events.first.then(listener1.complete);
      streamImpl.events.first.then(listener2.complete);

      streamImpl.add(const PeerSecureChannelRefreshed('peer-789'));

      final CryptoEvent event1 = await listener1.future;
      final CryptoEvent event2 = await listener2.future;

      expect(event1, isA<PeerSecureChannelRefreshed>());
      expect(event2, isA<PeerSecureChannelRefreshed>());
    });

    test('dispose closes the stream', () async {
      streamImpl.dispose();

      expect(streamImpl.events.isEmpty, completion(isTrue));
    });
  });

  // PRD-SC-01 §B8 — when an `onLog` hook is provided, both `add` and
  // `dispose` must invoke it with the documented log levels and message
  // shapes. This protects against a future refactor that silently drops
  // logging on either path.
  group('SignalCryptoEventStreamImpl onLog hook', () {
    test('add() logs every event with LogLevel.info and a stable description prefix', () async {
      final List<(LogLevel, String)> logs = <(LogLevel, String)>[];
      final SignalCryptoEventStreamImpl streamWithLog = SignalCryptoEventStreamImpl(
        onLog: (LogLevel level, String message) => logs.add((level, message)),
      );

      streamWithLog.add(const PeerSecureChannelRefreshed('peer-A'));
      streamWithLog.add(const PeerSecureChannelReset('peer-B'));

      expect(logs, hasLength(2));
      expect(logs[0].$1, equals(LogLevel.info));
      expect(logs[0].$2, contains('PeerSecureChannelRefreshed'));
      expect(logs[1].$1, equals(LogLevel.info));
      expect(logs[1].$2, contains('PeerSecureChannelReset'));
      expect(logs.toString(), isNot(contains('peer-')));

      streamWithLog.dispose();
    });

    test('dispose() emits a single LogLevel.debug entry', () async {
      final List<(LogLevel, String)> logs = <(LogLevel, String)>[];
      final SignalCryptoEventStreamImpl streamWithLog = SignalCryptoEventStreamImpl(
        onLog: (LogLevel level, String message) => logs.add((level, message)),
      );

      streamWithLog.dispose();

      final List<(LogLevel, String)> disposeLogs = logs.where((((LogLevel, String) e) => e.$2.contains('dispose'))).toList();
      expect(disposeLogs, hasLength(1));
      expect(disposeLogs.single.$1, equals(LogLevel.debug));
    });

    test('add() does NOT throw when onLog is null (default constructor)', () {
      final SignalCryptoEventStreamImpl plainStream = SignalCryptoEventStreamImpl();
      expect(() => plainStream.add(const PeerSecureChannelRefreshed('p')), returnsNormally);
      plainStream.dispose();
    });
  });

  group('CryptoEvent sealed class', () {
    test('sealed hierarchy covers both event types', () {
      const CryptoEvent refreshed = PeerSecureChannelRefreshed('a');
      const CryptoEvent reset = PeerSecureChannelReset('b');

      final String result = switch (refreshed) {
        PeerSecureChannelRefreshed(:final String peerId) => 'refreshed:$peerId',
        PeerSecureChannelReset(:final String peerId) => 'reset:$peerId',
        PeerSecureChannelDecryptFailed(:final String peerId) => 'decrypt_failed:$peerId',
        PeerMissingKyberPreKey(:final String peerId) => 'missing_kyber:$peerId',
      };
      expect(result, equals('refreshed:a'));

      final String result2 = switch (reset) {
        PeerSecureChannelRefreshed(:final String peerId) => 'refreshed:$peerId',
        PeerSecureChannelReset(:final String peerId) => 'reset:$peerId',
        PeerSecureChannelDecryptFailed(:final String peerId) => 'decrypt_failed:$peerId',
        PeerMissingKyberPreKey(:final String peerId) => 'missing_kyber:$peerId',
      };
      expect(result2, equals('reset:b'));
    });
  });
}
