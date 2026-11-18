import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

/// Abstract signed pre-key store that wraps [SignedPreKeyStore] from libsignal.
abstract class SignalSignedPreKeyStore extends SignedPreKeyStore {
  @override
  Future<SignedPreKeyRecord> loadSignedPreKey(int signedPreKeyId);

  @override
  Future<List<SignedPreKeyRecord>> loadSignedPreKeys();

  @override
  Future<void> storeSignedPreKey(int signedPreKeyId, SignedPreKeyRecord record);

  @override
  Future<bool> containsSignedPreKey(int signedPreKeyId);

  @override
  Future<void> removeSignedPreKey(int signedPreKeyId);
}
