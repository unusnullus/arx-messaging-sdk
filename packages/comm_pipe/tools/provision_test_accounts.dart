#!/usr/bin/env dart
// AM-3361 — creates the fixed accounts the live suites sign in to, ONCE.
//
// Each account is a fresh wallet enrolled with a signed `POST /v3/restore` under a
// pinned installation token, then signed in to again with `POST /v3/restore`
// (the challenge signature, the same token) to prove the path the suites take
// re-keys that one device rather than adding another.
//
// Every account is written to --out BEFORE it is registered, and its progress
// after each step, so a failure part-way loses no key: re-run with the same
// --out and it finishes the accounts it holds before making new ones. The file
// is the pool `COMM_PIPE_TEST_ACCOUNTS` takes (the progress keys are ignored).
// It holds wallet private keys: put it straight into the GitHub secret and
// delete it.
//
//   dart run tools/provision_test_accounts.dart --base-url "$TEST_BASE_URL" --confirm-host "$TEST_HOST" --out "$POOL_FILE"
// Use a dedicated test server and a private output path outside the repository.
//
// Every account this makes is a real account on the backend it names, so the
// host must be confirmed by name. Production also requires COMM_PIPE_ALLOW_REGISTER=1.

import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';

import 'utils/dev_defaults.dart';
import 'utils/registration_cli.dart';
import 'utils/registration_helper.dart';
import 'utils/test_account_pool.dart';

/// The most identities one suite takes: the fanout suite's sender and five receivers.
const int kDefaultPoolSize = 6;

Future<void> main(List<String> args) => runRegistrationCli(() => provisionTestAccounts(args), recovery: 'Re-run with the same --out file to resume.');

Future<void> provisionTestAccounts(List<String> args, {Map<String, String>? environment}) async {
  final Map<String, String> options = _parse(args);
  final String baseUrl = options['base-url'] ?? kDefaultBaseUrl;
  final int count = int.tryParse(options['count'] ?? '') ?? kDefaultPoolSize;
  final String host = Uri.parse(baseUrl).host;
  final String? out = options['out'];

  if (options['confirm-host'] != host) {
    stderr.writeln('Refusing: this registers up to $count real accounts on $host. Re-run with --confirm-host $host.');
    exitCode = 2;
    return;
  }
  if (out == null) {
    stderr.writeln('Missing --out <file>: every account is written there before it is registered.');
    exitCode = 2;
    return;
  }

  final refusal = productionRegistrationRefusal(baseUrl, environment: environment);
  if (refusal != null) {
    stderr.writeln(refusal);
    exitCode = 2;
    return;
  }

  final File file = File(out);
  final List<Map<String, dynamic>> entries = file.existsSync()
      ? (jsonDecode(file.readAsStringSync()) as List<dynamic>).cast<Map<String, dynamic>>()
      : <Map<String, dynamic>>[];

  for (final Map<String, dynamic> entry in entries) {
    if (entry['verified'] != true) await _finish(entry, baseUrl: baseUrl, save: () => _save(file, entries));
  }
  while (entries.where((Map<String, dynamic> e) => e['verified'] == true).length < count) {
    final WalletIdentity wallet = await const WalletRegistrationUtil().resolveWallet(generateWallet: true);
    final Map<String, dynamic> entry = <String, dynamic>{
      'private_key': wallet.privateKey,
      'installation_token': newInstallationToken(),
      'registered': false,
      'verified': false,
    };
    entries.add(entry);
    _save(file, entries);
    await _finish(entry, baseUrl: baseUrl, save: () => _save(file, entries));
  }

  final List<TestAccount> pool = parseTestAccountPool(file.readAsStringSync());
  stderr.writeln('Pool of ${pool.length} in $out:');
  for (final TestAccount account in pool) {
    stderr.writeln('  ${account.publicAddress}');
  }
}

/// Registers [entry] (unless an earlier run did), then restores it. A failed
/// register is followed by the restore anyway: the account may exist after all.
Future<void> _finish(Map<String, dynamic> entry, {required String baseUrl, required void Function() save}) async {
  final TestAccount account = TestAccount(
    privateKey: entry['private_key'] as String,
    installationToken: entry['installation_token'] as String,
  );
  TokenRegistrationException? registerError;
  if (entry['registered'] != true) {
    try {
      await _enroll(account, TokenRegistrationMode.register, baseUrl: baseUrl);
      entry['registered'] = true;
      save();
    } on TokenRegistrationException catch (e) {
      registerError = e;
    }
  }
  try {
    await _enroll(account, TokenRegistrationMode.restore, baseUrl: baseUrl);
  } on TokenRegistrationException {
    if (registerError != null) throw registerError;
    rethrow;
  }
  entry['registered'] = true;
  entry['verified'] = true;
  save();
  stderr.writeln('registered and restored ${account.publicAddress}');
}

Future<void> _enroll(TestAccount account, TokenRegistrationMode mode, {required String baseUrl}) async {
  await const RegistrationHelper().registerIdentity(
    RegistrationRequest(
      mode: mode,
      baseUrl: baseUrl,
      publicAddress: account.publicAddress,
      privateKey: account.privateKey,
      installationToken: account.installationToken,
      deviceName: kTestAccountDeviceName,
      apiUserAgentPrefix: kDefaultApiUserAgentPrefix,
      appVersion: kDefaultAppVersion,
      buildNumber: kDefaultBuildNumber,
      mtlsSecret: kDefaultMtlsSecret,
    ),
  );
}

void _save(File file, List<Map<String, dynamic>> entries) {
  file.writeAsStringSync(jsonEncode(entries), flush: true);
  if (!Platform.isWindows) Process.runSync('chmod', <String>['600', file.path]);
}

Map<String, String> _parse(List<String> args) {
  final Map<String, String> options = <String, String>{};
  for (int i = 0; i + 1 < args.length; i += 2) {
    if (args[i].startsWith('--')) options[args[i].substring(2)] = args[i + 1];
  }
  return options;
}
