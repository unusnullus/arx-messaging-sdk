import 'registration_key_payload.dart';

/// Opaque container for a batch of one-time pre-keys.
///
/// Used during pre-key replenishment: generate → upload → commit.
class PreKeyBatchPayload {
  final List<OneTimePreKeyEntry> preKeys;

  /// AM-1809 — one-time Kyber prekeys uploaded with [preKeys], or empty for a
  /// device that is not Kyber-capable. The backend takes exactly as many as
  /// EC prekeys (100) and replaces both inventories together.
  final List<KyberPreKeyEntry> kyberPreKeys;

  /// AM-1261 — opaque, client-only correlation token tying this payload back to
  /// the exact records produced by the [generatePreKeyBatch] call that returned
  /// it. [commitPreKeyBatch] uses it to commit the key material it was handed
  /// rather than a single shared field a concurrent generate could have
  /// clobbered. Never serialized to the server.
  final Object? batchToken;

  const PreKeyBatchPayload({required this.preKeys, this.kyberPreKeys = const <KyberPreKeyEntry>[], this.batchToken});
}
