import 'dart:convert';
import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart' as rust;
import 'package:crypto/crypto.dart';
import 'package:uuid/uuid.dart';
import 'package:web3dart/web3dart.dart';

const int _defaultSignedPreKeyId = 1;
const int _defaultInitialPrekeysAmount = 100;

enum TokenRegistrationMode { register, restore }

class WalletIdentity {
  final String publicAddress;
  final String privateKey;
  final bool generated;

  const WalletIdentity({required this.publicAddress, required this.privateKey, required this.generated});
}

class TokenRegistrationDetails {
  final TokenRegistrationMode mode;
  final String baseUrl;
  final WalletIdentity wallet;
  final String username;
  final String accessToken;
  final String? wipeCode;
  final int? inactivityWipeDays;

  const TokenRegistrationDetails({
    required this.mode,
    required this.baseUrl,
    required this.wallet,
    required this.username,
    required this.accessToken,
    required this.wipeCode,
    required this.inactivityWipeDays,
  });
}

class TokenRegistrationException implements Exception {
  final String message;
  final int? statusCode;
  final String? responseBody;

  const TokenRegistrationException(this.message, {this.statusCode, this.responseBody});

  @override
  String toString() {
    final String status = statusCode == null ? '' : ' (statusCode=$statusCode)';
    return 'TokenRegistrationException$message$status';
  }
}

typedef TokenRegistrationLog = void Function(String message, [Map<String, dynamic>? details]);

/// `data` of `POST /v3/restore/challenge`. With [scheme] `eip712_v1` the restore signs the
/// EIP-712 `RestoreDevice` struct over the device keys it carries (PRD-317); otherwise the
/// wallet's EIP-191 signature of [message] (PRD-277).
class RestoreChallenge {
  final String nonce;
  final String message;
  final String? scheme;
  final int? expiresAtMs;
  final Map<String, dynamic>? typedDataDomain;

  const RestoreChallenge({required this.nonce, required this.message, this.scheme, this.expiresAtMs, this.typedDataDomain});

  /// Parses the challenge `data` object.
  factory RestoreChallenge.fromJson(Map<String, dynamic> data) {
    final dynamic domain = data['typed_data_domain'];
    return RestoreChallenge(
      nonce: data['nonce']?.toString() ?? '',
      message: data['message']?.toString() ?? '',
      scheme: data['scheme']?.toString(),
      expiresAtMs: data['expires_at_ms'] is num ? (data['expires_at_ms'] as num).toInt() : null,
      typedDataDomain: domain is Map ? domain.cast<String, dynamic>() : null,
    );
  }

  /// The server advertised the EIP-712 device binding. Such a challenge is never
  /// signed with EIP-191 instead: one missing its inputs fails ([isComplete]).
  bool get bindsDevice => scheme == restoreDeviceBindingScheme;

  /// A device-binding challenge carries every EIP-712 input.
  bool get isComplete => !bindsDevice || (expiresAtMs != null && typedDataDomain != null);
}

/// Signs [challengeData] for [restoreBody] the way the app does: the EIP-712 device
/// binding over the body's keys when the challenge advertises it, else EIP-191 over
/// its message. Returns the `wallet_signature` and `signature_scheme` to send.
/// Throws [FormatException] when the challenge advertises `eip712_v1` without its
/// EIP-712 inputs, so a caller posts nothing rather than an unbound signature.
({String signature, String? scheme}) signRestoreChallengeForBody({
  required String privateKeyHex,
  required String publicAddress,
  required Map<String, dynamic> challengeData,
  required Map<String, dynamic> restoreBody,
}) {
  final RestoreChallenge challenge = RestoreChallenge.fromJson(challengeData);
  if (!challenge.isComplete) {
    throw const FormatException('eip712_v1 restore challenge lacks expires_at_ms or typed_data_domain');
  }
  if (!challenge.bindsDevice) {
    return (signature: signPersonalMessageHex(privateKeyHex: privateKeyHex, message: challenge.message), scheme: null);
  }
  return (
    signature: signRestoreDeviceHex(
      privateKeyHex: privateKeyHex,
      publicAddress: publicAddress,
      challenge: challenge,
      installationToken: restoreBody['installation_token'] as String,
      identityKey: base64Decode(restoreBody['identity_key'] as String),
      signedPrekeyId: restoreBody['signed_prekey_id'] as int,
      signedPrekey: base64Decode(restoreBody['signed_prekey'] as String),
    ),
    scheme: restoreDeviceBindingScheme,
  );
}

/// Challenge `scheme` for the EIP-712 device binding (PRD-317).
const String restoreDeviceBindingScheme = 'eip712_v1';

/// A fresh `installation_token`: the hash of a random device id, as the app
/// hashes its own.
String newInstallationToken() => sha256.convert(utf8.encode(const Uuid().v4())).toString();

/// The EIP-191 (`personal_sign`) signature of [message] by [privateKeyHex], as
/// `0x` + r ‖ s ‖ v in lowercase hex, v 27 or 28: what a wallet answers.
String signPersonalMessageHex({required String privateKeyHex, required String message}) {
  final Uint8List signature = EthPrivateKey.fromHex(privateKeyHex).signPersonalMessageToUint8List(Uint8List.fromList(utf8.encode(message)));
  return '0x${signature.map((int byte) => byte.toRadixString(16).padLeft(2, '0')).join()}';
}

/// The EIP-712 `RestoreDevice` signature (PRD-317 §4.2) by [privateKeyHex], as `0x` + r ‖ s ‖ v,
/// v 27 or 28. [identityKey] and [signedPrekey] are the bytes sent base64-encoded in the body
/// (33 bytes, `0x05` prefix included). The domain is `{name, version}` from the challenge.
///
/// With [kyberLastResortPrekey] (its decoded bytes, type byte included) and its id this is binding
/// `eip712_v2` (AM-1809): domain version `"2"` and the key's id and SHA-256 appended to the struct.
/// [operation] is the challenge's operation, `restore` or `rotate`.
String signRestoreDeviceHex({
  required String privateKeyHex,
  required String publicAddress,
  required RestoreChallenge challenge,
  required String installationToken,
  required Uint8List identityKey,
  required int signedPrekeyId,
  required Uint8List signedPrekey,
  int? kyberLastResortPrekeyId,
  Uint8List? kyberLastResortPrekey,
  String operation = 'restore',
}) {
  if ((kyberLastResortPrekeyId == null) != (kyberLastResortPrekey == null)) {
    throw ArgumentError('the Kyber last-resort prekey id and key go together');
  }
  final bool v2 = kyberLastResortPrekey != null;
  final int? expiresAtMs = challenge.expiresAtMs;
  final Map<String, dynamic>? domain = challenge.typedDataDomain;
  if (expiresAtMs == null || domain == null) {
    throw const FormatException('eip712_v1 restore challenge lacks expires_at_ms or typed_data_domain');
  }
  Uint8List utf8Hash(String value) => keccak256(Uint8List.fromList(utf8.encode(value)));
  Uint8List word(BigInt value) => Uint8List.fromList(hexToBytes(value.toRadixString(16).padLeft(64, '0')));

  final Uint8List domainSeparator = keccak256(
    Uint8List.fromList(<int>[
      ...utf8Hash('EIP712Domain(string name,string version)'),
      ...utf8Hash(domain['name'] as String),
      // The challenge advertises the v1 domain; binding v2 differs in the version alone.
      ...utf8Hash(v2 ? '2' : domain['version'] as String),
    ]),
  );
  final Uint8List structHash = keccak256(
    Uint8List.fromList(<int>[
      ...utf8Hash(
        'RestoreDevice(address address,string operation,bytes32 nonce,uint64 expiresAtMs,string installationToken,'
        'bytes identityKey,uint32 signedPrekeyId,bytes32 signedPrekeyHash'
        '${v2 ? ',uint32 kyberLastResortPrekeyId,bytes32 kyberLastResortPrekeyHash' : ''})',
      ),
      ...word(BigInt.parse(publicAddress.substring(2), radix: 16)),
      ...utf8Hash(operation),
      ...hexToBytes(challenge.nonce),
      ...word(BigInt.from(expiresAtMs)),
      ...utf8Hash(installationToken),
      ...keccak256(identityKey),
      ...word(BigInt.from(signedPrekeyId)),
      ...sha256.convert(signedPrekey).bytes,
      if (v2) ...word(BigInt.from(kyberLastResortPrekeyId!)),
      if (v2) ...sha256.convert(kyberLastResortPrekey).bytes,
    ]),
  );
  final Uint8List digest = keccak256(Uint8List.fromList(<int>[0x19, 0x01, ...domainSeparator, ...structHash]));
  final MsgSignature signature = sign(digest, hexToBytes(privateKeyHex));
  return '0x${signature.r.toRadixString(16).padLeft(64, '0')}${signature.s.toRadixString(16).padLeft(64, '0')}'
      '${signature.v.toRadixString(16).padLeft(2, '0')}';
}

/// The EIP-55 address of [privateKeyHex].
String addressOfPrivateKey(String privateKeyHex) => EthPrivateKey.fromHex(privateKeyHex).address.eip55With0x;

class WalletRegistrationUtil {
  final int signedPreKeyId;
  final int initialPrekeysAmount;

  const WalletRegistrationUtil({this.signedPreKeyId = _defaultSignedPreKeyId, this.initialPrekeysAmount = _defaultInitialPrekeysAmount});

  Future<WalletIdentity> resolveWallet({required bool generateWallet, String? publicAddress, String? privateKey}) async {
    final bool hasAddress = (publicAddress ?? '').isNotEmpty;
    final bool hasPrivate = (privateKey ?? '').isNotEmpty;

    if (hasAddress && hasPrivate) {
      return WalletIdentity(publicAddress: publicAddress!, privateKey: privateKey!, generated: false);
    }

    if (!generateWallet) {
      throw StateError('Missing wallet arguments. Provide publicAddress/privateKey or set generateWallet=true.');
    }

    final EthPrivateKey ethPrivateKey = EthPrivateKey.createRandom(Random.secure());
    final address = ethPrivateKey.address;
    final String privateKeyHex = ethPrivateKey.privateKeyInt.toUnsigned(256).toRadixString(16).padLeft(64, '0');

    return WalletIdentity(publicAddress: address.eip55With0x, privateKey: privateKeyHex, generated: true);
  }

  /// The `/v3/restore` body.
  ///
  /// [installationToken] is the device-slot key: a restore that presents the
  /// token the device was enrolled with re-keys that device in place, a new one
  /// enrolls another device on the account. Null mints a fresh one.
  ///
  /// With [challenge] the body proves the wallet the way the app does: the
  /// EIP-712 device binding when the challenge advertises it (PRD-317), else
  /// EIP-191 over its message (PRD-277); never a `private_key`. Without it, the
  /// legacy hash of the wallet key, which the backend accepts until the cutoff.
  Map<String, dynamic> buildRegisterRequest({
    required WalletIdentity wallet,
    String firebaseToken = '',
    String? installationToken,
    RestoreChallenge? challenge,
    String? deviceName,
    TokenRegistrationLog? logger,
  }) {
    // AM-1809: the keys come from Rust libsignal; the library must be loaded
    // (`register` does it; a direct caller runs `initArxSignalRust()` first).
    if (!rust.isArxSignalRustLoaded) {
      throw StateError('arx_signal_rust is not loaded: await initArxSignalRust() before buildRegisterRequest');
    }
    final rust.GeneratedIdentity identityKeyPair = rust.generateIdentityKeyPair();
    final rust.GeneratedKey signedPreKeyRecord = rust.generateSignedPreKey(identityKeyPair: identityKeyPair.keyPair, id: signedPreKeyId);
    final List<rust.GeneratedKey> preKeys = rust.generatePreKeys(startId: 0, count: initialPrekeysAmount);

    logger?.call('generated signal keys', <String, dynamic>{'signedPreKeyId': signedPreKeyRecord.id, 'prekeysCount': preKeys.length});

    // PRD-201: backend rejects register/restore without installation_token (422).
    // Hash a fresh device id the same way the main app does before sending.
    final String token = installationToken ?? newInstallationToken();
    final Uint8List identityKey = identityKeyPair.publicKey;
    final Uint8List signedPrekey = signedPreKeyRecord.publicKey;
    final String? signature = challenge == null
        ? null
        : challenge.bindsDevice
        ? signRestoreDeviceHex(
            privateKeyHex: wallet.privateKey,
            publicAddress: wallet.publicAddress,
            challenge: challenge,
            installationToken: token,
            identityKey: identityKey,
            signedPrekeyId: signedPreKeyRecord.id,
            signedPrekey: signedPrekey,
          )
        : signPersonalMessageHex(privateKeyHex: wallet.privateKey, message: challenge.message);

    return <String, dynamic>{
      'identity_key': base64Encode(identityKey),
      'signed_prekey': base64Encode(signedPrekey),
      'signed_prekey_id': signedPreKeyRecord.id,
      'signed_prekey_signature': base64Encode(signedPreKeyRecord.signature),
      'public_address': wallet.publicAddress,
      if (challenge == null) 'private_key': sha256.convert(utf8.encode(wallet.privateKey)).toString(),
      if (challenge != null) 'challenge_nonce': challenge.nonce,
      if (signature != null) 'wallet_signature': signature,
      if (challenge != null && challenge.bindsDevice) 'signature_scheme': restoreDeviceBindingScheme,
      'installation_token': token,
      if (deviceName != null) 'device_name': deviceName,
      'firebase_registration_token': firebaseToken,
      'prekeys': preKeys
          .map((rust.GeneratedKey preKey) => <String, dynamic>{'id': preKey.id, 'key': base64Encode(preKey.publicKey)})
          .toList(),
    };
  }

  _TokenRegistrationHttpRequest _buildHttpRequest({
    required String baseUrl,
    required TokenRegistrationMode mode,
    required String apiUserAgentPrefix,
    required String appVersion,
    required String buildNumber,
    required String mtlsSecret,
    required Map<String, dynamic> requestBody,
  }) {
    final String userAgent = _buildUserAgent(apiUserAgentPrefix: apiUserAgentPrefix, appVersion: appVersion, buildNumber: buildNumber);

    return _TokenRegistrationHttpRequest(
      endpoint: _buildEndpoint(baseUrl: baseUrl, mode: mode),
      userAgent: userAgent,
      headers: _buildHeaders(userAgent: userAgent, mtlsSecret: mtlsSecret),
      body: requestBody,
    );
  }

  /// Both modes enrol through `/v3/restore`: an unknown address is created there, and
  /// `/v3/register` no longer exists (PRD-317).
  Uri _buildEndpoint({required String baseUrl, required TokenRegistrationMode mode}) {
    return Uri.parse('${baseUrl.replaceFirst(RegExp(r'/$'), '')}/v3/restore');
  }

  String _buildUserAgent({required String apiUserAgentPrefix, required String appVersion, required String buildNumber}) {
    return '$apiUserAgentPrefix$appVersion+$buildNumber';
  }

  Map<String, String> _buildHeaders({required String userAgent, required String mtlsSecret}) {
    return <String, String>{
      HttpHeaders.acceptHeader: 'application/json',
      HttpHeaders.contentTypeHeader: 'application/json',
      HttpHeaders.userAgentHeader: userAgent,
      'mtls_secret': mtlsSecret,
    };
  }

  Future<TokenRegistrationDetails> register({
    required String baseUrl,
    required TokenRegistrationMode mode,
    required String apiUserAgentPrefix,
    required String appVersion,
    required String buildNumber,
    required String mtlsSecret,
    required bool generateWallet,
    String? publicAddress,
    String? privateKey,
    String firebaseToken = '',
    String? installationToken,
    String? deviceName,
    bool signRestoreChallenge = true,
    TokenRegistrationLog? logger,
  }) async {
    final WalletIdentity wallet = await resolveWallet(generateWallet: generateWallet, publicAddress: publicAddress, privateKey: privateKey);

    final RestoreChallenge? challenge = signRestoreChallenge
        ? await _issueRestoreChallenge(
            baseUrl: baseUrl,
            wallet: wallet,
            headers: _buildHeaders(
              userAgent: _buildUserAgent(apiUserAgentPrefix: apiUserAgentPrefix, appVersion: appVersion, buildNumber: buildNumber),
              mtlsSecret: mtlsSecret,
            ),
            logger: logger,
          )
        : null;

    if (!rust.isArxSignalRustLoaded) await rust.initArxSignalRust();
    final Map<String, dynamic> requestBody = buildRegisterRequest(
      wallet: wallet,
      firebaseToken: firebaseToken,
      installationToken: installationToken,
      challenge: challenge,
      deviceName: deviceName,
      logger: logger,
    );

    final _TokenRegistrationHttpRequest request = _buildHttpRequest(
      baseUrl: baseUrl,
      mode: mode,
      apiUserAgentPrefix: apiUserAgentPrefix,
      appVersion: appVersion,
      buildNumber: buildNumber,
      mtlsSecret: mtlsSecret,
      requestBody: requestBody,
    );

    final _TokenRegistrationHttpResponse response = await _registerHttp(request: request, logger: logger);

    final Map<String, dynamic> decodedResponse = _decodeResponseBody(response.body, statusCode: response.statusCode);
    if (response.statusCode < 200 || response.statusCode >= 300 || decodedResponse['success'] != true) {
      throw TokenRegistrationException('Registration request failed', statusCode: response.statusCode, responseBody: response.body);
    }

    final dynamic rawData = decodedResponse['data'];
    if (rawData is! Map) {
      throw TokenRegistrationException(
        'Registration response missing data object',
        statusCode: response.statusCode,
        responseBody: response.body,
      );
    }
    final Map<String, dynamic> data = rawData.cast<String, dynamic>();

    final String? username = data['username']?.toString();
    final String? accessToken = data['access_token']?.toString();
    if (username == null || accessToken == null) {
      throw TokenRegistrationException(
        'Registration response missing required fields',
        statusCode: response.statusCode,
        responseBody: response.body,
      );
    }

    return TokenRegistrationDetails(
      mode: mode,
      baseUrl: baseUrl,
      wallet: wallet,
      username: username,
      accessToken: accessToken,
      wipeCode: data['wipe_code']?.toString(),
      inactivityWipeDays: data['inactivity_wipe_days'] is int
          ? data['inactivity_wipe_days'] as int
          : int.tryParse(data['inactivity_wipe_days']?.toString() ?? ''),
    );
  }

  /// `POST /v3/restore/challenge` (PRD-277, PRD-317). The signature is made in
  /// [buildRegisterRequest], once the device keys it may cover exist.
  Future<RestoreChallenge> _issueRestoreChallenge({
    required String baseUrl,
    required WalletIdentity wallet,
    required Map<String, String> headers,
    TokenRegistrationLog? logger,
  }) async {
    final _TokenRegistrationHttpResponse response = await _registerHttp(
      request: _TokenRegistrationHttpRequest(
        endpoint: Uri.parse('${baseUrl.replaceFirst(RegExp(r'/$'), '')}/v3/restore/challenge'),
        userAgent: headers[HttpHeaders.userAgentHeader] ?? '',
        headers: headers,
        body: <String, dynamic>{'public_address': wallet.publicAddress, 'operation': 'restore'},
      ),
      logger: logger,
    );
    final Map<String, dynamic> decoded = _decodeResponseBody(response.body, statusCode: response.statusCode);
    final dynamic data = decoded['data'];
    if (response.statusCode < 200 || response.statusCode >= 300 || decoded['success'] != true || data is! Map) {
      throw TokenRegistrationException('Restore challenge request failed', statusCode: response.statusCode, responseBody: response.body);
    }
    final String nonce = data['nonce']?.toString() ?? '';
    final String message = data['message']?.toString() ?? '';
    if (nonce.isEmpty || message.isEmpty) {
      throw TokenRegistrationException(
        'Restore challenge missing nonce or message',
        statusCode: response.statusCode,
        responseBody: response.body,
      );
    }
    final RestoreChallenge challenge = RestoreChallenge.fromJson(data.cast<String, dynamic>());
    // Fail closed: an advertised device binding is never downgraded to EIP-191.
    if (!challenge.isComplete) {
      throw TokenRegistrationException(
        'Restore challenge advertises eip712_v1 without its EIP-712 inputs',
        statusCode: response.statusCode,
        responseBody: response.body,
      );
    }
    return challenge;
  }

  Future<_TokenRegistrationHttpResponse> _registerHttp({
    required _TokenRegistrationHttpRequest request,
    TokenRegistrationLog? logger,
  }) async {
    final HttpClient client = HttpClient();
    try {
      final HttpClientRequest httpRequest = await client.postUrl(request.endpoint);
      request.headers.forEach(httpRequest.headers.set);
      final body = utf8.encode(jsonEncode(request.body));
      httpRequest.headers.contentLength = body.length;
      httpRequest.add(body);

      logger?.call('sending registration request', <String, dynamic>{'endpoint': request.endpoint.toString()});

      final HttpClientResponse response = await httpRequest.close();
      final String responseBody = await response.transform(utf8.decoder).join();

      return _TokenRegistrationHttpResponse(statusCode: response.statusCode, body: responseBody);
    } finally {
      client.close(force: true);
    }
  }

  Map<String, dynamic> _decodeResponseBody(String body, {required int statusCode}) {
    final dynamic raw;
    try {
      raw = jsonDecode(body);
    } catch (_) {
      throw TokenRegistrationException('Registration response is not valid JSON', statusCode: statusCode, responseBody: body);
    }
    if (raw is Map<String, dynamic>) return raw;
    if (raw is Map) return raw.cast<String, dynamic>();
    throw TokenRegistrationException('Registration response JSON is not an object', statusCode: statusCode, responseBody: body);
  }
}

class _TokenRegistrationHttpRequest {
  final Uri endpoint;
  final String userAgent;
  final Map<String, String> headers;
  final Map<String, dynamic> body;

  const _TokenRegistrationHttpRequest({required this.endpoint, required this.userAgent, required this.headers, required this.body});
}

class _TokenRegistrationHttpResponse {
  final int statusCode;
  final String body;

  const _TokenRegistrationHttpResponse({required this.statusCode, required this.body});
}
