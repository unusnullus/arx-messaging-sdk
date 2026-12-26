import 'dart:convert';

import '../types/event_type.dart';
import 'event_codec.dart';

/// Wraps an inner [EventCodec] with an outer base64 frame.
///
/// Registered for every [EventType] whose [EventType.b64encode] is
/// `true`. The DI/factory layer is responsible for wiring up the
/// registrations from a registry; this codec itself unconditionally
/// adds (and strips) the outer base64 layer.
class Base64WrapperCodec implements StoringEventCodec {
  final EventCodec _inner;

  const Base64WrapperCodec({required EventCodec inner}) : _inner = inner;

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async {
    final String inner = await _inner.encode(payload, recipientId: recipientId, type: type);
    return base64Encode(utf8.encode(inner));
  }

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async {
    final String decoded = utf8.decode(base64Decode(encodedPayload));
    return _inner.decode(decoded, senderId: senderId, type: type, encryptionType: encryptionType);
  }

  @override
  Future<Map<String, dynamic>> decodeStoring(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    required Future<void> Function(Map<String, dynamic> payload) store,
    String? encryptionType,
  }) async {
    final EventCodec inner = _inner;
    if (inner is! StoringEventCodec) {
      return decode(encodedPayload, senderId: senderId, type: type, encryptionType: encryptionType);
    }
    final String decoded = utf8.decode(base64Decode(encodedPayload));
    return inner.decodeStoring(decoded, senderId: senderId, type: type, store: store, encryptionType: encryptionType);
  }
}
