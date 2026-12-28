import 'dart:convert';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' show addressOfPrivateKey;
import 'package:test/test.dart';

import '../../tools/provision_test_accounts.dart' as provision;
import '../../tools/register_token_dart.dart' as registration;
import '../../tools/utils/test_account_pool.dart';

class _Console implements Stdout {
  final buffer = StringBuffer();

  @override
  void writeln([Object? object = '']) => buffer.writeln(object);

  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}

Future<({int code, String out, String err})> _run(Future<void> Function(List<String>) command, List<String> args) async {
  final out = _Console();
  final err = _Console();
  final previous = exitCode;
  try {
    exitCode = 0;
    await IOOverrides.runZoned(() => command(args), stdout: () => out, stderr: () => err);
    return (code: exitCode, out: out.buffer.toString(), err: err.buffer.toString());
  } finally {
    exitCode = previous;
  }
}

void main() {
  final key = '12' * 32;
  final address = addressOfPrivateKey(key);
  late String endpoint;
  late List<String> args;
  late File pool;
  late List<String> poolArgs;
  late int requests;
  late int? failFrom;

  setUp(() async {
    final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    addTearDown(() => server.close(force: true));
    requests = 0;
    failFrom = null;
    server.listen((request) async {
      await request.drain<void>();
      requests++;
      if (failFrom != null && requests >= failFrom!) {
        request.response.statusCode = 503;
        request.response.write('synthetic-private-error');
      } else {
        request.response.write(
          jsonEncode({
            'success': true,
            'data': request.uri.path.endsWith('/challenge')
                ? {'nonce': '1' * 64, 'message': 'test challenge'}
                : {'username': 'fixture-user', 'access_token': 'fixture-token', 'wipe_code': 'fixture-wipe', 'inactivity_wipe_days': 30},
          }),
        );
      }
      await request.response.close();
    });
    endpoint = 'http://${server.address.host}:${server.port}/private-endpoint';
    args = ['--base-url=$endpoint', '--public-address=$address', '--private-key=$key', '--verbose=true'];
    final dir = await Directory.systemTemp.createTemp('sdk-cli-');
    addTearDown(() => dir.delete(recursive: true));
    pool = File('${dir.path}/pool.json');
    poolArgs = ['--base-url', endpoint, '--confirm-host', server.address.host, '--out', pool.path, '--count', '1'];
  });

  void expectPrivate(String log) {
    for (final value in [key, address, 'fixture-token', 'fixture-wipe', 'fixture-user', 'private-endpoint', 'synthetic-private-error']) {
      expect(log, isNot(contains(value)));
    }
  }

  test('plain output and verbose progress omit credentials and account details', () async {
    final result = await _run(registration.main, args);
    expect(result.code, 0);
    expect(result.out, contains('mode=register'));
    expect(result.err, contains('completed successfully'));
    expectPrivate(result.out + result.err);
  });

  test('explicit text output preserves the original fields and order', () async {
    final result = await _run(registration.main, [...args, '--show-secrets']);
    expect(result.code, 0);
    expect(const LineSplitter().convert(result.out), [
      'username=fixture-user',
      'accessToken=fixture-token',
      'publicAddress=$address',
      'privateKey=$key',
      'walletGenerated=false',
      'wipeCode=fixture-wipe',
      'inactivityWipeDays=30',
    ]);
    expectPrivate(result.err);
  });

  test('JSON alone does not opt into credential output', () async {
    final result = await _run(registration.main, [...args, '--json', '--verbose=false']);
    expect(result.code, 0);
    expect(result.err, isEmpty);
    expect(jsonDecode(result.out), {'mode': 'register', 'walletGenerated': false, 'inactivityWipeDays': 30});
    expectPrivate(result.out);
  });

  test('verbose restore keeps JSON parseable and private with explicit false', () async {
    final result = await _run(registration.main, [...args, '--mode=restore', '--json', '--show-secrets=false']);
    expect(result.code, 0);
    expect(jsonDecode(result.out), {'mode': 'restore', 'walletGenerated': false, 'inactivityWipeDays': 30});
    expectPrivate(result.out + result.err);
  });

  test('explicit opt-in returns the original JSON fields on stdout alone', () async {
    final result = await _run(registration.main, [...args, '--json', '--show-secrets']);
    expect(result.code, 0);
    expect(jsonDecode(result.out), {
      'mode': 'register',
      'baseUrl': endpoint,
      'publicAddress': address,
      'username': 'fixture-user',
      'privateKey': key,
      'accessToken': 'fixture-token',
      'wipeCode': 'fixture-wipe',
      'walletGenerated': false,
      'inactivityWipeDays': 30,
    });
    expectPrivate(result.err);
  });

  test('a generated wallet requires explicit key retrieval before registration', () async {
    final generate = ['--base-url=$endpoint', '--generate-wallet', '--json'];
    final refused = await _run(registration.main, generate);
    expect(refused.code, 2);
    expect(refused.err, contains('--show-secrets'));
    expect(requests, 0);
    final result = await _run(registration.main, [...generate, '--show-secrets']);
    expect(result.code, 0);
    final data = jsonDecode(result.out) as Map<String, dynamic>;
    expect(data['walletGenerated'], isTrue);
    expect(addressOfPrivateKey(data['privateKey'] as String), data['publicAddress']);
  });

  test('even opt-in and verbose errors omit the response body and endpoint', () async {
    failFrom = 2;
    final result = await _run(registration.main, [...args, '--show-secrets']);
    expect(result.code, 1);
    expect(result.out, isEmpty);
    expect(result.err, contains('HTTP 503'));
    expectPrivate(result.err);
  });

  group('production pool provisioning', () {
    Future<({int code, String out, String err})> runPool({String? allow, String host = kProductionApiHost}) {
      final environment = {if (allow != null) 'COMM_PIPE_ALLOW_REGISTER': allow};
      return HttpOverrides.runZoned(
        () => _run((args) => provision.provisionTestAccounts(args, environment: environment), [
          '--base-url',
          'https://$kProductionApiHost/api',
          '--confirm-host',
          host,
          '--out',
          pool.path,
          '--count',
          '1',
        ]),
        createHttpClient: (_) => throw StateError('Production tests must never open an HTTP client'),
      );
    }

    test('confirming the host alone cannot create a pool or resume an interrupted one', () async {
      final fresh = await runPool();
      expect(fresh.code, 2);
      expect(fresh.err, contains('COMM_PIPE_ALLOW_REGISTER=1'));
      expect(pool.existsSync(), isFalse);

      final pending = jsonEncode([
        {'private_key': key, 'installation_token': '34' * 32, 'registered': true, 'verified': false},
      ]);
      pool.writeAsStringSync(pending);
      final resumed = await runPool(allow: '0');
      expect(resumed.code, 2);
      expect(resumed.err, contains('COMM_PIPE_ALLOW_REGISTER=1'));
      expectPrivate(resumed.out + resumed.err);
      expect(pool.readAsStringSync(), pending);
    });

    test('explicit opt-in still requires host confirmation and permits a completed pool', () async {
      pool.writeAsStringSync(
        jsonEncode([
          {'private_key': key, 'installation_token': '34' * 32, 'registered': true, 'verified': true},
        ]),
      );
      final wrongHost = await runPool(allow: '1', host: 'dev.example.org');
      expect(wrongHost.code, 2);
      expect(wrongHost.err, contains('--confirm-host'));
      expect((await runPool(allow: '1')).code, 0);
    });
  });

  test('provisioning can resume after a failed restore with the same account and token', () async {
    failFrom = 3;
    final failed = await _run(provision.main, poolArgs);
    expect(failed.code, 1);
    expect(failed.err, contains('HTTP 503'));
    expectPrivate(failed.out + failed.err);
    final account = parseTestAccountPool(pool.readAsStringSync()).single;
    failFrom = null;
    requests = 0;
    final resumed = await _run(provision.main, poolArgs);
    expect(resumed.code, 0);
    expect(requests, 2);
    expect(parseTestAccountPool(pool.readAsStringSync()).single.toJson(), account.toJson());
    for (final value in [account.privateKey, account.installationToken]) {
      expect(failed.out + failed.err + resumed.out + resumed.err, isNot(contains(value)));
    }
    requests = 0;
    expect((await _run(provision.main, poolArgs)).code, 0);
    expect(requests, 0);
  });

  test('invalid pool JSON never appears in diagnostics or gets overwritten', () async {
    const input = '{"private_key":"synthetic-private-error"';
    pool.writeAsStringSync(input);
    final failed = await _run(provision.main, poolArgs);
    expect(failed.code, 1);
    expectPrivate(failed.out + failed.err);
    expect(pool.readAsStringSync(), input);
    expect(requests, 0);
  });
}
