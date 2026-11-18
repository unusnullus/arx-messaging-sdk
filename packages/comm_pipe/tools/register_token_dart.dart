#!/usr/bin/env dart

import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';

import 'utils/test_account_pool.dart' show productionRegistrationRefusal;
import 'utils/dev_defaults.dart';
import 'utils/registration_helper.dart';

Future<void> main(List<String> args) async {
  final _Config config = _Config.fromArgs(args);
  if (config.showHelp) {
    _printUsage();
    return;
  }

  final String? validationError = config.validate();
  if (validationError != null) {
    stderr.writeln('[register_token_dart] $validationError');
    _printUsage();
    exitCode = 2;
    return;
  }

  if (config.mode == TokenRegistrationMode.register) {
    final String? refusal = productionRegistrationRefusal(config.baseUrl);
    if (refusal != null) {
      stderr.writeln('[register_token_dart] $refusal');
      exitCode = 64;
      return;
    }
  }

  const RegistrationHelper helper = RegistrationHelper();
  final RegisteredIdentity identity;
  try {
    identity = await helper.registerIdentity(
      RegistrationRequest(
        baseUrl: config.baseUrl,
        mode: config.mode,
        apiUserAgentPrefix: config.apiUserAgentPrefix,
        appVersion: config.appVersion,
        buildNumber: config.buildNumber,
        mtlsSecret: config.mtlsSecret,
        generateWallet: config.generateWallet,
        publicAddress: config.publicAddress,
        privateKey: config.privateKey,
        firebaseToken: config.firebaseToken,
        installationToken: config.installationToken,
      ),
      logger: config.verbose ? (String message, [Map<String, dynamic>? details]) => _log(config, message, details) : null,
    );
  } on TokenRegistrationException catch (error) {
    stderr.writeln('[register_token_dart] $error');
    if (error.responseBody != null && error.responseBody!.isNotEmpty) {
      stderr.writeln(error.responseBody);
    }
    exitCode = 1;
    return;
  }

  final Map<String, dynamic> output = <String, dynamic>{
    'mode': identity.mode.name,
    'baseUrl': identity.baseUrl,
    'publicAddress': identity.publicAddress,
    'privateKey': identity.privateKey,
    'walletGenerated': identity.walletGenerated,
    'username': identity.username,
    'accessToken': identity.accessToken,
    'wipeCode': identity.wipeCode,
    'inactivityWipeDays': identity.inactivityWipeDays,
  };

  if (config.outputJson) {
    stdout.writeln(jsonEncode(output));
  } else {
    stdout.writeln('username=${output['username']}');
    stdout.writeln('accessToken=${output['accessToken']}');
    stdout.writeln('publicAddress=${output['publicAddress']}');
    stdout.writeln('privateKey=${output['privateKey']}');
    stdout.writeln('walletGenerated=${output['walletGenerated']}');
    stdout.writeln('wipeCode=${output['wipeCode']}');
    stdout.writeln('inactivityWipeDays=${output['inactivityWipeDays']}');
  }

  _log(config, 'completed successfully');
}

class _Config {
  final TokenRegistrationMode mode;
  final String baseUrl;
  final String? publicAddress;
  final String? privateKey;
  final String firebaseToken;
  final bool generateWallet;
  final bool verbose;
  final bool outputJson;
  final bool showHelp;
  final String apiUserAgentPrefix;
  final String mtlsSecret;
  final String appVersion;
  final String buildNumber;

  /// The device-slot key. A restore that names the token the device was
  /// enrolled with re-keys that device; none mints a new one, a new device.
  final String? installationToken;

  const _Config({
    required this.mode,
    required this.baseUrl,
    required this.publicAddress,
    required this.privateKey,
    required this.firebaseToken,
    required this.generateWallet,
    required this.verbose,
    required this.outputJson,
    required this.showHelp,
    required this.apiUserAgentPrefix,
    required this.mtlsSecret,
    required this.appVersion,
    required this.buildNumber,
    this.installationToken,
  });

  factory _Config.fromArgs(List<String> args) {
    final Map<String, String> parsed = _parseArgs(args);
    final String modeRaw = (parsed['mode'] ?? 'register').toLowerCase();
    return _Config(
      mode: modeRaw == 'restore' ? TokenRegistrationMode.restore : TokenRegistrationMode.register,
      baseUrl: parsed['base-url'] ?? kDefaultBaseUrl,
      publicAddress: parsed['public-address'],
      privateKey: parsed['private-key'],
      firebaseToken: parsed['firebase-token'] ?? '',
      generateWallet: (parsed['generate-wallet'] ?? 'false').toLowerCase() == 'true',
      verbose: (parsed['verbose'] ?? 'false').toLowerCase() == 'true',
      outputJson: (parsed['json'] ?? 'false').toLowerCase() == 'true',
      showHelp: parsed.containsKey('help') || parsed.containsKey('h'),
      apiUserAgentPrefix: parsed['api-user-agent-prefix'] ?? kDefaultApiUserAgentPrefix,
      mtlsSecret: parsed['mtls-secret'] ?? kDefaultMtlsSecret,
      appVersion: parsed['app-version'] ?? kDefaultAppVersion,
      buildNumber: parsed['build-number'] ?? kDefaultBuildNumber,
      installationToken: parsed['installation-token'],
    );
  }

  String? validate() {
    if (!generateWallet && (publicAddress ?? '').isEmpty) {
      return 'Missing required --public-address.';
    }
    if (!generateWallet && (privateKey ?? '').isEmpty) {
      return 'Missing required --private-key.';
    }
    return null;
  }
}

void _log(_Config config, String message, [Map<String, dynamic>? details]) {
  if (!config.verbose) return;
  if (details == null) {
    stdout.writeln('[register_token_dart][verbose] $message');
    return;
  }
  stdout.writeln('[register_token_dart][verbose] $message: ${jsonEncode(details)}');
}

Map<String, String> _parseArgs(List<String> args) {
  final Map<String, String> values = <String, String>{};
  for (int i = 0; i < args.length; i++) {
    final String arg = args[i];
    if (!arg.startsWith('--')) continue;
    final List<String> keyValue = arg.substring(2).split('=');
    if (keyValue.length > 1) {
      values[keyValue.first] = keyValue.sublist(1).join('=');
      continue;
    }
    final String key = keyValue.first;
    final bool hasValue = i + 1 < args.length && !args[i + 1].startsWith('--');
    if (hasValue) {
      values[key] = args[i + 1];
      i++;
    } else {
      values[key] = 'true';
    }
  }
  return values;
}

void _printUsage() {
  stdout.writeln('''
register_token_dart: pure Dart register/restore utility.

Usage:
  dart run tools/register_token_dart.dart [options]

Required:
  --public-address=<wallet_public_address>
  --private-key=<wallet_private_key>
  (or use --generate-wallet=true to auto-generate both)

Options:
  --mode=register|restore                    (default: register; register on
                                             production needs COMM_PIPE_ALLOW_REGISTER=1)
  --installation-token=<64 hex>              (default: a new one, i.e. a new device;
                                             restore with the enrolled one re-keys it)
  --base-url=$kDefaultBaseUrl (default: PRODUCTION backend)
  --firebase-token=<token>                   (default: empty string)
  --generate-wallet=true|false               (default: false)
  --api-user-agent-prefix=<prefix>           (default from dev env API_USER_AGENT)
  --app-version=<semver>                     (default: 0.0.0)
  --build-number=<build>                     (default: 0)
  --mtls-secret=<secret>                     (default from dev env MTSL_SECRET)
  --verbose=true|false                       (default: false)
  --json=true|false                          (default: false)
  --help

Examples:
  dart run tools/register_token_dart.dart \\
    --public-address=<address> \\
    --private-key=<private_key>

  dart run tools/register_token_dart.dart \\
    --mode=restore \\
    --public-address=<address> \\
    --private-key=<private_key> \\
    --json=true

  dart run tools/register_token_dart.dart \\
    --generate-wallet=true \\
    --verbose=true \\
    --json=true
''');
}
