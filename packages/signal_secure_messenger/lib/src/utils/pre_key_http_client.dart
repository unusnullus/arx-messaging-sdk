import 'dart:convert';
import 'dart:io';

import 'package:signal_crypto/signal_crypto_lifecycle.dart';

/// Self-contained HTTP client for pre-key fetch and upload operations.
///
/// Uses [dart:io] `HttpClient` directly — no Dio, Retrofit, or
/// app-layer dependencies. Handles Bearer auth and mTLS internally.
///
/// ```dart
/// final client = PreKeyHttpClient(
///   baseUri: Uri.parse('https://api.example.com:443/api/'),
///   accessTokenProvider: () async => userProfile.accessToken,
///   securityContext: mySecurityContext, // optional mTLS
/// );
///
/// SecureMessengerFactory.create(
///   fetchPreKeys: client.fetchPreKeys,
///   uploadPreKeys: client.uploadPreKeys,
///   // ...
/// );
/// ```
class PreKeyHttpClient {
  final Uri _baseUri;
  final Future<String> Function() _accessTokenProvider;
  final SecurityContext? _securityContext;

  HttpClient? _httpClient;

  PreKeyHttpClient({required Uri baseUri, required Future<String> Function() accessTokenProvider, SecurityContext? securityContext})
    : _baseUri = baseUri.path.endsWith('/') ? baseUri : baseUri.replace(path: '${baseUri.path}/'),
      _accessTokenProvider = accessTokenProvider,
      _securityContext = securityContext;

  /// `GET {baseUri}v3/user/{peerId}/prekey`
  ///
  /// Server response shape:
  /// ```json
  /// { "status": 200, "success": true, "data": { "identity_key": "...", ... } }
  /// ```
  Future<RemotePreKeyData> fetchPreKeys(String peerId) async {
    final Uri uri = _baseUri.resolve('v3/user/${Uri.encodeComponent(peerId)}/prekey');
    final Map<String, dynamic> envelope = await _get(uri);
    final Map<String, dynamic> data = envelope['data'] as Map<String, dynamic>;

    return RemotePreKeyData(
      publicIdentityKey: data['identity_key'] as String,
      publicSignedPreKey: data['signed_prekey'] as String,
      signedPreKeySignature: data['signed_prekey_signature'] as String,
      signedPreKeyId: data['signed_prekey_id'] as int,
      publicOneTimePreKey: data['prekey'] as String?,
      oneTimePreKeyId: data['prekey_id'] as int?,
      kyberPreKeyId: data['kyber_prekey_id'] as int?,
      publicKyberPreKey: data['kyber_prekey'] as String?,
      kyberPreKeySignature: data['kyber_prekey_signature'] as String?,
      binding: PeerDeviceBinding.fromJson(data['binding']),
    );
  }

  /// `POST {baseUri}v3/user/prekeys`
  ///
  /// Request body: `{ "prekeys": [{ "id": int, "key": String }, ...] }`, plus
  /// `"kyber_prekeys": [{ "id", "key", "signature" }, ...]` for a Kyber-capable
  /// device (AM-1809).
  Future<void> uploadPreKeys(PreKeyBatchPayload batch) async {
    final Uri uri = _baseUri.resolve('v3/user/prekeys');
    final Map<String, dynamic> body = <String, dynamic>{
      'prekeys': batch.preKeys.map((OneTimePreKeyEntry e) => <String, dynamic>{'id': e.id, 'key': e.publicKey}).toList(),
      if (batch.kyberPreKeys.isNotEmpty) 'kyber_prekeys': batch.kyberPreKeys.map((KyberPreKeyEntry e) => e.toJson()).toList(),
    };
    await _post(uri, body);
  }

  /// Releases the underlying HTTP client.
  ///
  /// Safe to call multiple times. A new client is created lazily
  /// on the next request.
  void dispose() {
    _httpClient?.close();
    _httpClient = null;
  }

  // ── Private helpers ───────────────────────────────────────────

  HttpClient get _client {
    return _httpClient ??= HttpClient(context: _securityContext);
  }

  Future<Map<String, dynamic>> _get(Uri uri) async {
    final HttpClientRequest request = await _client.getUrl(uri);
    await _applyHeaders(request);
    final HttpClientResponse response = await request.close();
    return _parseResponse(uri, response);
  }

  Future<Map<String, dynamic>> _post(Uri uri, Map<String, dynamic> body) async {
    final HttpClientRequest request = await _client.postUrl(uri);
    await _applyHeaders(request);
    request.headers.contentType = ContentType.json;
    request.add(utf8.encode(jsonEncode(body)));
    final HttpClientResponse response = await request.close();
    return _parseResponse(uri, response);
  }

  Future<void> _applyHeaders(HttpClientRequest request) async {
    final String token = await _accessTokenProvider();
    request.headers.set('Authorization', 'Bearer $token');
    request.headers.set('Accept', 'application/json');
  }

  Future<Map<String, dynamic>> _parseResponse(Uri uri, HttpClientResponse response) async {
    final String body = await response.transform(utf8.decoder).join();

    if (response.statusCode < 200 || response.statusCode >= 300) {
      throw PreKeyHttpException(statusCode: response.statusCode, uri: uri, body: body);
    }

    if (body.isEmpty) {
      return <String, dynamic>{};
    }

    return jsonDecode(body) as Map<String, dynamic>;
  }
}

/// Thrown when a pre-key HTTP request fails with a non-2xx status.
class PreKeyHttpException implements Exception {
  final int statusCode;
  final Uri uri;
  final String body;

  const PreKeyHttpException({required this.statusCode, required this.uri, required this.body});

  @override
  String toString() => 'PreKeyHttpException($statusCode): $uri — $body';
}
