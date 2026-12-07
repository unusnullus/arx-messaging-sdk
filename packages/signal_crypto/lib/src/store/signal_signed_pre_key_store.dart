import 'package:signal_crypto/signal_types.dart';

/// Abstract signed pre-key store.
abstract class SignalSignedPreKeyStore {
  Future<SignedPreKeyRecord> loadSignedPreKey(int signedPreKeyId);

  Future<List<SignedPreKeyRecord>> loadSignedPreKeys();

  Future<void> storeSignedPreKey(int signedPreKeyId, SignedPreKeyRecord record);

  Future<bool> containsSignedPreKey(int signedPreKeyId);

  Future<void> removeSignedPreKey(int signedPreKeyId);
}
