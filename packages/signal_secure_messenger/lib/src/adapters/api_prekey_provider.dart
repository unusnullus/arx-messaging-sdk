import 'package:signal_crypto/signal_crypto_lifecycle.dart';

/// Implements [PreKeyProvider] by delegating to an app-provided
/// fetch function that calls the server HTTP API.
///
/// The fetch function is injected at construction — this adapter
/// has zero knowledge of HTTP, Dio, or server URLs.
class ApiPreKeyProvider implements PreKeyProvider {
  final Future<RemotePreKeyData> Function(String peerId) _fetchRemotePreKeys;

  ApiPreKeyProvider({required Future<RemotePreKeyData> Function(String peerId) fetchRemotePreKeys})
    : _fetchRemotePreKeys = fetchRemotePreKeys;

  @override
  Future<RemotePreKeyData> fetchPreKeys(String peerId) => _fetchRemotePreKeys(peerId);
}
