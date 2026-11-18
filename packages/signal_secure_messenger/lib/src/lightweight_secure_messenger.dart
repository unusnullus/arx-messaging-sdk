import 'package:comm_pipe/comm_pipe.dart';

/// Constrained-runtime variant of [SecureMessenger] for background notification
/// flows (iOS NSE, Android FCM background isolate).
abstract interface class LightweightSecureMessenger {
  /// Fetch and non-destructively decrypt the inbound event identified by [uuid].
  Future<LightweightDecodeResult?> processInboundEventByUuid(String uuid);

  /// Release any handles held by the lightweight messenger.
  Future<void> dispose();
}

class LightweightDecodeResult {
  final String uuid;
  final EventType type;
  final String senderAddr;
  final Map<String, dynamic> decodedPayload;
  final int? timestamp;

  const LightweightDecodeResult({
    required this.uuid,
    required this.type,
    required this.senderAddr,
    required this.decodedPayload,
    required this.timestamp,
  });
}
