import 'package:comm_pipe/comm_pipe.dart';

typedef RegistrationLogFn = void Function(String message, [Map<String, dynamic>? details]);

class RegistrationRequest {
  final TokenRegistrationMode mode;
  final String baseUrl;
  final bool generateWallet;
  final String? publicAddress;
  final String? privateKey;
  final String firebaseToken;
  final String apiUserAgentPrefix;
  final String appVersion;
  final String buildNumber;
  final String mtlsSecret;

  /// The device-slot key; null mints a fresh one (a new device).
  final String? installationToken;
  final String? deviceName;

  const RegistrationRequest({
    this.mode = TokenRegistrationMode.register,
    required this.baseUrl,
    this.generateWallet = false,
    this.publicAddress,
    this.privateKey,
    this.firebaseToken = '',
    required this.apiUserAgentPrefix,
    required this.appVersion,
    required this.buildNumber,
    required this.mtlsSecret,
    this.installationToken,
    this.deviceName,
  });
}

class RegisteredIdentity {
  final TokenRegistrationMode mode;
  final String baseUrl;
  final String publicAddress;
  final String privateKey;
  final String username;
  final String accessToken;

  /// The exact device-slot token sent with this enrollment.
  final String? installationToken;
  final bool walletGenerated;
  final String? wipeCode;
  final int? inactivityWipeDays;

  const RegisteredIdentity({
    required this.mode,
    required this.baseUrl,
    required this.publicAddress,
    required this.privateKey,
    required this.username,
    required this.accessToken,
    required this.walletGenerated,
    this.installationToken,
    this.wipeCode,
    this.inactivityWipeDays,
  });

  factory RegisteredIdentity.fromDetails(TokenRegistrationDetails details, {String? installationToken}) {
    return RegisteredIdentity(
      mode: details.mode,
      baseUrl: details.baseUrl,
      publicAddress: details.wallet.publicAddress,
      privateKey: details.wallet.privateKey,
      username: details.username,
      accessToken: details.accessToken,
      installationToken: installationToken,
      walletGenerated: details.wallet.generated,
      wipeCode: details.wipeCode,
      inactivityWipeDays: details.inactivityWipeDays,
    );
  }
}

class RegistrationHelper {
  final WalletRegistrationUtil _util;

  const RegistrationHelper({WalletRegistrationUtil util = const WalletRegistrationUtil()}) : _util = util;

  Future<RegisteredIdentity> registerIdentity(RegistrationRequest request, {RegistrationLogFn? logger}) async {
    // Choose once before enrollment: routing must use the same device slot that
    // the restore signature and server session bind, never a later new token.
    final String installationToken = request.installationToken ?? newInstallationToken();
    final details = await _util.register(
      baseUrl: request.baseUrl,
      mode: request.mode,
      apiUserAgentPrefix: request.apiUserAgentPrefix,
      appVersion: request.appVersion,
      buildNumber: request.buildNumber,
      mtlsSecret: request.mtlsSecret,
      generateWallet: request.generateWallet,
      publicAddress: request.publicAddress,
      privateKey: request.privateKey,
      firebaseToken: request.firebaseToken,
      installationToken: installationToken,
      deviceName: request.deviceName,
      logger: logger,
    );
    return RegisteredIdentity.fromDetails(details, installationToken: installationToken);
  }
}
