import 'dart:convert';

/// PRD-CP-43 — minimal payload model for the package's self-heartbeat
/// liveness probe (`EventType.commPipeHeartbeat`).
///
/// Intentionally tiny (two fields) and plaintext: it travels via the
/// `PassthroughCodec` as plain JSON on the wire. [sentAtMs] lets the
/// inbound side compute round-trip time when the echo arrives; [seq] is
/// a per-session counter used only for log correlation.
class HeartbeatMessage {
  /// Send time in milliseconds since epoch — used to compute round-trip
  /// time when the echo arrives back over the realtime transport.
  final int sentAtMs;

  /// Monotonic per-session counter, for log correlation only.
  final int seq;

  const HeartbeatMessage({required this.sentAtMs, required this.seq});

  /// Wire keys are single-character to keep the payload minimal:
  /// `t` = sent-at timestamp (ms), `s` = sequence number.
  factory HeartbeatMessage.fromMap(Map<String, dynamic> map) {
    final dynamic t = map['t'];
    if (t is! num) {
      throw const FormatException('heartbeat payload must contain numeric "t" (sentAtMs)');
    }
    final dynamic s = map['s'];
    return HeartbeatMessage(sentAtMs: t.toInt(), seq: s is num ? s.toInt() : 0);
  }

  factory HeartbeatMessage.fromJson(String json) {
    final dynamic decoded = jsonDecode(json);
    if (decoded is! Map<String, dynamic>) {
      throw const FormatException('heartbeat payload must be a JSON object');
    }
    return HeartbeatMessage.fromMap(decoded);
  }

  Map<String, dynamic> toMap() => <String, dynamic>{'t': sentAtMs, 's': seq};

  String toJson() => jsonEncode(toMap());
}
