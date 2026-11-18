import 'dart:convert';
import 'dart:io';

/// Signs the restore challenge for the body about to be posted: returns the
/// `wallet_signature` and, for the EIP-712 device binding, its `signature_scheme`
/// (PRD-317). The body already carries the device keys the signature may cover.
typedef RestoreChallengeSigner =
    ({String signature, String? scheme}) Function(Map<String, dynamic> challenge, Map<String, dynamic> restoreBody);

/// Self-contained HTTP client for user registration against the ARX API.
///
/// Uses [dart:io] `HttpClient` directly — no Dio, Retrofit, or
/// app-layer dependencies. Follows the same pattern as [PreKeyHttpClient].
///
/// The server expects specific field names that differ from the opaque
/// crypto fields returned by `SecureMessenger.generateRegistrationFields()`.
/// This client handles the translation internally.
class RegistrationHttpClient {
  final Uri _baseUri;
  final String _apiUserAgentPrefix;
  final String _appVersion;
  final String _buildNumber;
  final String _mtlsSecret;

  HttpClient? _httpClient;

  RegistrationHttpClient({
    required Uri baseUri,
    required String apiUserAgentPrefix,
    required String appVersion,
    required String buildNumber,
    required String mtlsSecret,
  }) : _baseUri = baseUri.path.endsWith('/') ? baseUri : baseUri.replace(path: '${baseUri.path}/'),
       _apiUserAgentPrefix = apiUserAgentPrefix,
       _appVersion = appVersion,
       _buildNumber = buildNumber,
       _mtlsSecret = mtlsSecret;

  /// Enrols [publicAddress] (creating the account when it is new) through
  /// `POST /v3/restore/challenge` → `POST /v3/restore`; `/v3/register` no longer
  /// exists (PRD-317).
  ///
  /// [cryptoFields] is the opaque map from
  /// `SecureMessenger.generateRegistrationFields()`; its field names are
  /// translated to the server's before sending. [signChallenge] proves the
  /// wallet — see `comm_pipe`'s `signRestoreChallengeForBody`.
  Future<RegistrationResult> register({
    required String publicAddress,
    required String installationToken,
    required Map<String, dynamic> cryptoFields,
    required RestoreChallengeSigner signChallenge,
    String firebaseToken = '',
  }) async {
    final Uri challengeUri = _baseUri.resolve('v3/restore/challenge');
    final Map<String, dynamic> challengeEnvelope = await _post(challengeUri, <String, dynamic>{
      'public_address': publicAddress,
      'operation': 'restore',
    });
    final dynamic challenge = challengeEnvelope['data'];
    if (challengeEnvelope['success'] != true || challenge is! Map || challenge['nonce'] == null) {
      throw RegistrationHttpException(statusCode: 0, uri: challengeUri, body: jsonEncode(challengeEnvelope));
    }
    final Map<String, dynamic> challengeData = challenge.cast<String, dynamic>();

    final Uri uri = _baseUri.resolve('v3/restore');
    final Map<String, dynamic> body = _buildRequestBody(
      publicAddress: publicAddress,
      installationToken: installationToken,
      cryptoFields: cryptoFields,
      firebaseToken: firebaseToken,
    );
    final ({String signature, String? scheme}) signed = signChallenge(challengeData, body);
    body['challenge_nonce'] = challengeData['nonce'];
    body['wallet_signature'] = signed.signature;
    if (signed.scheme != null) {
      body['signature_scheme'] = signed.scheme;
    }

    final Map<String, dynamic> envelope = await _post(uri, body);

    if (envelope['success'] != true) {
      throw RegistrationHttpException(statusCode: 0, uri: uri, body: jsonEncode(envelope));
    }

    final dynamic rawData = envelope['data'];
    if (rawData is! Map) {
      throw RegistrationHttpException(statusCode: 0, uri: uri, body: 'Response missing data object: ${jsonEncode(envelope)}');
    }
    final Map<String, dynamic> data = rawData.cast<String, dynamic>();

    final String? username = data['username']?.toString();
    final String? accessToken = data['access_token']?.toString();
    if (username == null || accessToken == null) {
      throw RegistrationHttpException(statusCode: 0, uri: uri, body: 'Response missing required fields: ${jsonEncode(envelope)}');
    }

    return RegistrationResult(username: username, accessToken: accessToken);
  }

  void dispose() {
    _httpClient?.close();
    _httpClient = null;
  }

  // ── Private helpers ───────────────────────────────────────────

  /// Translates crypto fields from `generateRegistrationFields()` format
  /// to the server's expected format.
  ///
  /// Adapter returns:          Server expects:
  ///   public_identity_key   →   identity_key
  ///   public_signed_pre_key →   signed_prekey
  ///   signed_pre_key_id     →   signed_prekey_id
  ///   signed_pre_key_signature → signed_prekey_signature
  ///   one_time_pre_keys[].id        → prekeys[].id
  ///   one_time_pre_keys[].public_key → prekeys[].key
  Map<String, dynamic> _buildRequestBody({
    required String publicAddress,
    required String installationToken,
    required Map<String, dynamic> cryptoFields,
    required String firebaseToken,
  }) {
    final List<dynamic> sourcePreKeys = (cryptoFields['one_time_pre_keys'] as List<dynamic>?) ?? <dynamic>[];

    return <String, dynamic>{
      'public_address': publicAddress,
      'installation_token': installationToken,
      'firebase_registration_token': firebaseToken,
      'identity_key': cryptoFields['public_identity_key'],
      'signed_prekey': cryptoFields['public_signed_pre_key'],
      'signed_prekey_id': cryptoFields['signed_pre_key_id'],
      'signed_prekey_signature': cryptoFields['signed_pre_key_signature'],
      'prekeys': sourcePreKeys
          .map((dynamic pk) => <String, dynamic>{'id': (pk as Map<String, dynamic>)['id'], 'key': pk['public_key']})
          .toList(),
    };
  }

  HttpClient get _client {
    return _httpClient ??= HttpClient();
  }

  String get _userAgent => '$_apiUserAgentPrefix$_appVersion+$_buildNumber';

  Future<Map<String, dynamic>> _post(Uri uri, Map<String, dynamic> body) async {
    final HttpClientRequest request = await _client.postUrl(uri);
    request.headers.set(HttpHeaders.acceptHeader, 'application/json');
    request.headers.set(HttpHeaders.contentTypeHeader, 'application/json');
    request.headers.set(HttpHeaders.userAgentHeader, _userAgent);
    request.headers.set('mtls_secret', _mtlsSecret);
    request.add(utf8.encode(jsonEncode(body)));

    final HttpClientResponse response = await request.close();
    final String responseBody = await response.transform(utf8.decoder).join();

    if (response.statusCode < 200 || response.statusCode >= 300) {
      throw RegistrationHttpException(statusCode: response.statusCode, uri: uri, body: responseBody);
    }

    if (responseBody.isEmpty) {
      return <String, dynamic>{};
    }

    return jsonDecode(responseBody) as Map<String, dynamic>;
  }
}

/// Result of a successful user registration.
class RegistrationResult {
  final String username;
  final String accessToken;

  const RegistrationResult({required this.username, required this.accessToken});
}

/// Thrown when a registration HTTP request fails.
class RegistrationHttpException implements Exception {
  final int statusCode;
  final Uri uri;
  final String body;

  const RegistrationHttpException({required this.statusCode, required this.uri, required this.body});

  @override
  String toString() => 'RegistrationHttpException($statusCode): $uri — $body';
}
