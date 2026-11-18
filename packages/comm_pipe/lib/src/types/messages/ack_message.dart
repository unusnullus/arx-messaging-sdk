import 'dart:convert';

/// Payload model for `message_ack` events.
class AckMessage {
  final List<String> acknowledgedEventUuids;

  const AckMessage({required this.acknowledgedEventUuids});

  factory AckMessage.fromMap(Map<String, dynamic> map) {
    final dynamic raw = _extractAcknowledgedEventUuids(map);
    if (raw is! List) {
      throw const FormatException('message_ack payload must contain acknowledgedEventUuids list');
    }

    final ids = raw.whereType<String>().where((id) => id.isNotEmpty).toList(growable: false);
    if (ids.length != raw.length) {
      throw const FormatException('acknowledgedEventUuids must contain non-empty strings only');
    }

    return AckMessage(acknowledgedEventUuids: ids);
  }

  static dynamic _extractAcknowledgedEventUuids(Map<String, dynamic> map) {
    final direct = map['acknowledgedEventUuids'];
    if (direct != null) return direct;

    final nestedPayload = map['payload'];
    if (nestedPayload is Map<String, dynamic>) {
      return nestedPayload['acknowledgedEventUuids'];
    }
    if (nestedPayload is Map) {
      return nestedPayload['acknowledgedEventUuids'];
    }
    if (nestedPayload is String && nestedPayload.isNotEmpty) {
      try {
        final dynamic decoded = jsonDecode(nestedPayload);
        if (decoded is Map<String, dynamic>) {
          return decoded['acknowledgedEventUuids'];
        }
        if (decoded is Map) {
          return decoded['acknowledgedEventUuids'];
        }
      } catch (_) {
        return null;
      }
    }

    return null;
  }

  factory AckMessage.fromJson(String json) {
    final dynamic decoded = jsonDecode(json);
    if (decoded is! Map<String, dynamic>) {
      throw const FormatException('message_ack payload must be a JSON object');
    }
    return AckMessage.fromMap(decoded);
  }

  Map<String, dynamic> toMap() {
    return <String, dynamic>{'acknowledgedEventUuids': acknowledgedEventUuids};
  }

  String toJson() => jsonEncode(toMap());
}
