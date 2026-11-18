import 'dart:convert';

import '../types/event_type.dart';
import 'event_codec.dart';

/// No-op codec that JSON-encodes on [encode] and JSON-decodes on [decode].
///
/// Used as the fallback when no codec is registered for an [EventType]
/// and none is passed in [SendOptions].
class PassthroughCodec implements EventCodec {
  const PassthroughCodec();

  @override
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required EventType type}) async => jsonEncode(payload);

  @override
  Future<Map<String, dynamic>> decode(
    String encodedPayload, {
    required String senderId,
    required EventType type,
    String? encryptionType,
  }) async => jsonDecode(encodedPayload) as Map<String, dynamic>;
}
