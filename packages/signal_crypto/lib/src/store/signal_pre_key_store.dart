import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

/// Abstract pre-key store that wraps [PreKeyStore] from libsignal.
abstract class SignalPreKeyStore extends PreKeyStore {
  @override
  Future<PreKeyRecord> loadPreKey(int preKeyId);

  @override
  Future<void> storePreKey(int preKeyId, PreKeyRecord record);

  @override
  Future<bool> containsPreKey(int preKeyId);

  @override
  Future<void> removePreKey(int preKeyId);

  /// Returns the highest stored one-time pre-key ID, or `null` if none exist.
  ///
  /// Used by key generation to choose the next ID and avoid collisions
  /// when replenishing pre-keys after registration.
  Future<int?> getLastPreKeyId();

  /// Returns the number of stored one-time pre-keys still available for
  /// incoming sessions. Used by proactive replenishment (PRD-235 IT-7) to
  /// decide whether the pool needs topping up.
  Future<int> countPreKeys();
}
