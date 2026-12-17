import 'package:comm_pipe/comm_pipe.dart';
import 'package:test/test.dart';

import '../../tools/utils/registration_helper.dart';

class _Registration extends WalletRegistrationUtil {
  final List<String?> enrolledTokens = <String?>[];

  @override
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
    enrolledTokens.add(installationToken);
    return TokenRegistrationDetails(
      mode: mode,
      baseUrl: baseUrl,
      wallet: const WalletIdentity(publicAddress: 'account', privateKey: 'synthetic', generated: false),
      username: 'fixture',
      accessToken: 'synthetic-bearer',
      wipeCode: null,
      inactivityWipeDays: null,
    );
  }
}

RegistrationRequest _request({String? installationToken}) => RegistrationRequest(
  mode: TokenRegistrationMode.restore,
  baseUrl: 'https://test.invalid/api',
  apiUserAgentPrefix: 'fixture',
  appVersion: '1',
  buildNumber: '1',
  mtlsSecret: 'synthetic',
  installationToken: installationToken,
);

void main() {
  test('fixed account token is the exact token retained after restore', () async {
    final registration = _Registration();
    final identity = await RegistrationHelper(util: registration).registerIdentity(_request(installationToken: 'fixed-device'));
    expect(registration.enrolledTokens, <String>['fixed-device']);
    expect(identity.installationToken, registration.enrolledTokens.single);
  });

  test('a generated device token is chosen before enrollment and retained unchanged', () async {
    final registration = _Registration();
    final helper = RegistrationHelper(util: registration);
    final first = await helper.registerIdentity(_request());
    final second = await helper.registerIdentity(_request());
    expect(first.installationToken, matches(RegExp(r'^[0-9a-f]{64}$')));
    expect(first.installationToken, registration.enrolledTokens[0]);
    expect(second.installationToken, registration.enrolledTokens[1]);
    expect(second.installationToken, isNot(first.installationToken));
  });
}
