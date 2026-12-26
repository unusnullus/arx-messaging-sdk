import '../types/event_type.dart';

/// Symmetric encode/decode contract for event payloads.
///
/// Implementations wrap encryption (Signal Protocol), compression (gzip),
/// or serialisation layers. The pipe calls [encode] before handing an
/// outbound event to the transport, and [decode] after receiving an inbound
/// raw event.
abstract class EventCodec {
  /// Encode [payload] into a transport-ready string.
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type});

  /// Decode a transport string back into a payload map.
  ///
  /// [encryptionType] (AM-1310) is the opaque wire routing hint the transport
  /// extracted at ingest (e.g. `sk` / `pair_wise`), or null when the sender did
  /// not stamp it. Codecs that route by encryption mode may use it; others
  /// ignore it. Kept optional so it is additive for existing implementers.
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required EventType type, String? encryptionType});
}

/// AM-5301 — a codec whose decode settles something of its own, a one-time
/// message key above all, and can wait with that.
abstract interface class StoringEventCodec implements EventCodec {
  /// [decode], but [store] is awaited with the payload BEFORE that is settled.
  /// So at every moment one of the two is there: the key that can decode the
  /// bytes again, or whatever [store] has kept.
  ///
  /// When [store] throws, nothing is settled and that error, or one made of it,
  /// is thrown. [store] is not called for bytes without such a key, or whose
  /// payload cannot be read. It must not use the codec.
  Future<Map<String, dynamic>> decodeStoring(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    required Future<void> Function(Map<String, dynamic> payload) store,
    String? encryptionType,
  });
}
