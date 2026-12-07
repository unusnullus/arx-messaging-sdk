import 'package:signal_crypto/signal_types.dart';

/// Abstract pre-key store.
abstract class SignalPreKeyStore {
  Future<PreKeyRecord> loadPreKey(int preKeyId);

  Future<void> storePreKey(int preKeyId, PreKeyRecord record);

  Future<bool> containsPreKey(int preKeyId);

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
