import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' show addressOfPrivateKey;

/// AM-3361 — the fixed accounts the live suites sign in to, so a run against
/// production registers no new account (each new one reads as a real sign-up).
///
/// The pool is JSON, `[{"private_key": "<64 hex>", "installation_token": "<64 hex>"}, …]`,
/// read from `COMM_PIPE_TEST_ACCOUNTS` (a GitHub secret in CI) and written once
/// by `tools/provision_test_accounts.dart`. Each account always presents the
/// same `installation_token`, so `/v3/restore` re-keys its one device in place
/// rather than enrolling another device on every run.
class TestAccount {
  final String privateKey;
  final String installationToken;

  const TestAccount({required this.privateKey, required this.installationToken});

  /// The account's EIP-55 address, derived from [privateKey].
  String get publicAddress => addressOfPrivateKey(privateKey);

  Map<String, String> toJson() => <String, String>{'private_key': privateKey, 'installation_token': installationToken};

  @override
  String toString() => 'TestAccount(<redacted>)';
}

/// The production API host: a registration there is a real sign-up.
const String kProductionApiHost = 'signal.arx.pro';

/// Why a tool must not register a fresh account on [baseUrl], or null when it
/// may: anywhere but production, or with `COMM_PIPE_ALLOW_REGISTER=1`.
String? productionRegistrationRefusal(String baseUrl, {Map<String, String>? environment}) {
  final Map<String, String> env = environment ?? Platform.environment;
  if (Uri.parse(baseUrl).host != kProductionApiHost || env['COMM_PIPE_ALLOW_REGISTER'] == '1') return null;
  return 'Refusing to register a new account on $kProductionApiHost: each one reads as a real sign-up (AM-3361). '
      'Pass --base-url for a dev server, or set COMM_PIPE_ALLOW_REGISTER=1 if you really mean production.';
}

/// What the pool accounts' one device is called in the account's device list.
const String kTestAccountDeviceName = 'comm_pipe feature tests';

final RegExp _hex64 = RegExp(r'^(0x)?[0-9a-fA-F]{64}$');

/// Parses the pool. Null or blank is an empty pool; anything malformed throws
/// a [FormatException] that names the entry, never its values.
List<TestAccount> parseTestAccountPool(String? raw) {
  if (raw == null || raw.trim().isEmpty) return const <TestAccount>[];
  final dynamic decoded;
  try {
    decoded = jsonDecode(raw);
  } on FormatException {
    throw const FormatException('COMM_PIPE_TEST_ACCOUNTS is not valid JSON');
  }
  if (decoded is! List) throw const FormatException('COMM_PIPE_TEST_ACCOUNTS must be a JSON array');
  final List<TestAccount> accounts = <TestAccount>[];
  for (int i = 0; i < decoded.length; i++) {
    final dynamic entry = decoded[i];
    final dynamic privateKey = entry is Map ? entry['private_key'] : null;
    final dynamic installationToken = entry is Map ? entry['installation_token'] : null;
    if (privateKey is! String || !_hex64.hasMatch(privateKey)) {
      throw FormatException('COMM_PIPE_TEST_ACCOUNTS[$i].private_key must be 64 hex digits');
    }
    if (installationToken is! String || !_hex64.hasMatch(installationToken)) {
      throw FormatException('COMM_PIPE_TEST_ACCOUNTS[$i].installation_token must be 64 hex digits');
    }
    accounts.add(TestAccount(privateKey: privateKey, installationToken: installationToken));
  }
  final Set<String> addresses = accounts.map((TestAccount a) => a.publicAddress.toLowerCase()).toSet();
  if (addresses.length != accounts.length) throw const FormatException('COMM_PIPE_TEST_ACCOUNTS holds the same wallet twice');
  return accounts;
}
