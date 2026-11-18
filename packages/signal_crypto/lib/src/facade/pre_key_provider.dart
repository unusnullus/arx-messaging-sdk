import 'models/remote_pre_key_data.dart';

/// Fetches remote pre-key bundles for session establishment.
///
/// Implemented by ApiPreKeyProvider in the adapter layer (HTTP call).
/// Injected into SignalCodec / InternalSessionManager at construction.
abstract class PreKeyProvider {
  /// Fetches the pre-key data for [peerId] from the server.
  Future<RemotePreKeyData> fetchPreKeys(String peerId);
}
