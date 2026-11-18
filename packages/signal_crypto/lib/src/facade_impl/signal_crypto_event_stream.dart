import 'dart:async';

import 'package:pipe_log/pipe_log.dart';

import '../facade/crypto_event_stream.dart';

/// Broadcast [StreamController]-based implementation of
/// [CryptoEventStream] and [CryptoEventSink].
///
/// The codec/session layer adds events via the [CryptoEventSink]
/// interface. The adapter layer listens via [CryptoEventStream].
class SignalCryptoEventStreamImpl implements CryptoEventStream, CryptoEventSink {
  final StreamController<CryptoEvent> _controller = StreamController<CryptoEvent>.broadcast();
  final LogFn? _onLog;

  SignalCryptoEventStreamImpl({LogFn? onLog}) : _onLog = onLog;

  @override
  Stream<CryptoEvent> get events => _controller.stream;

  @override
  void add(CryptoEvent event) {
    _onLog?.call(LogLevel.info, 'CryptoEvent emitted: ${_describe(event)}');
    _controller.add(event);
  }

  /// Closes the underlying stream controller.
  void dispose() {
    _onLog?.call(LogLevel.debug, 'CryptoEventStream: dispose');
    _controller.close();
  }

  String _describe(CryptoEvent event) {
    return switch (event) {
      PeerSecureChannelRefreshed() => 'PeerSecureChannelRefreshed(peerId=${event.peerId})',
      PeerSecureChannelReset() => 'PeerSecureChannelReset(peerId=${event.peerId})',
      PeerSecureChannelDecryptFailed() => 'PeerSecureChannelDecryptFailed(peerId=${event.peerId}, kind=${event.kind.name})',
    };
  }
}
