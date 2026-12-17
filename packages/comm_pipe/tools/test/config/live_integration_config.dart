// ignore_for_file: avoid_print

import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:comm_pipe/comm_pipe.dart' show Envelope, LogLevel, TokenRegistrationMode;
import 'package:sqlite3/sqlite3.dart' as sqlite;
import 'package:test/test.dart';

import '../../drivers/comm_rx_driver.dart';
import '../../pipe_factory.dart';
import '../../utils/comm_config.dart';
import '../../utils/dev_defaults.dart';
import '../../utils/registration_helper.dart';
import '../../utils/test_account_pool.dart';

export 'package:comm_pipe/comm_pipe.dart' show LogLevel;
export '../../pipe_factory.dart' show CommPipeConfig;
export '../../utils/registration_helper.dart' show RegistrationHelper, RegistrationRequest, RegisteredIdentity;

class LiveIntegrationConfig {
  final bool enabled;
  final bool verboseLogs;

  /// Snapshot of the selected server's multi_device_send_enabled feature flag.
  final bool multiDeviceSendEnabled;
  final String baseUrl;
  final String outboundEndpoint;
  final String pusherHost;
  final String pusherScheme;
  final int pusherPort;
  final String pusherKey;
  final String pusherAuthEndpoint;
  final String apiUserAgentPrefix;
  final String appVersion;
  final String buildNumber;
  final String mtlsSecret;
  final int activityTimeoutMs;
  final int pongTimeoutMs;
  final int connectionTimeoutSeconds;
  final int ackTimeoutSeconds;
  final int receiveTimeoutSeconds;

  /// AM-3361 — the fixed accounts the suites sign in to (`COMM_PIPE_TEST_ACCOUNTS`).
  final List<TestAccount> testAccounts;

  /// `COMM_PIPE_ALLOW_REGISTER=1`: with no pool, register a fresh account per
  /// identity, as the suites did before AM-3361. Only for a dev server: on
  /// production every one of them reads as a real sign-up.
  final bool allowRegistration;

  const LiveIntegrationConfig({
    required this.enabled,
    required this.verboseLogs,
    required this.baseUrl,
    required this.outboundEndpoint,
    required this.pusherHost,
    required this.pusherScheme,
    required this.pusherPort,
    required this.pusherKey,
    required this.pusherAuthEndpoint,
    required this.apiUserAgentPrefix,
    required this.appVersion,
    required this.buildNumber,
    required this.mtlsSecret,
    required this.activityTimeoutMs,
    required this.pongTimeoutMs,
    required this.connectionTimeoutSeconds,
    required this.ackTimeoutSeconds,
    required this.receiveTimeoutSeconds,
    this.multiDeviceSendEnabled = false,
    this.testAccounts = const <TestAccount>[],
    this.allowRegistration = false,
  });

  factory LiveIntegrationConfig.fromEnvironment({Map<String, String>? environment}) {
    final env = environment ?? Platform.environment;
    final bool enabled = env['COMM_PIPE_RUN_LIVE_INTEGRATION'] == '1';
    final String? deviceRouting = env['COMM_PIPE_MULTI_DEVICE_SEND_ENABLED'];
    if ((enabled || deviceRouting != null) && deviceRouting != 'true' && deviceRouting != 'false') {
      throw StateError('Set COMM_PIPE_MULTI_DEVICE_SEND_ENABLED to the selected server feature flag (true or false).');
    }
    return LiveIntegrationConfig(
      enabled: enabled,
      multiDeviceSendEnabled: deviceRouting == 'true',
      verboseLogs: env['COMM_PIPE_LIVE_VERBOSE'] != '0',
      baseUrl: env['COMM_PIPE_BASE_URL'] ?? kDefaultBaseUrl,
      outboundEndpoint: env['COMM_PIPE_OUTBOUND_ENDPOINT'] ?? kDefaultOutboundEndpoint,
      pusherHost: env['COMM_PIPE_PUSHER_HOST'] ?? kDefaultPusherHost,
      pusherScheme: env['COMM_PIPE_PUSHER_SCHEME'] ?? kDefaultPusherScheme,
      pusherPort: int.tryParse(env['COMM_PIPE_PUSHER_PORT'] ?? '') ?? kDefaultPusherPort,
      pusherKey: env['COMM_PIPE_PUSHER_KEY'] ?? kDefaultPusherKey,
      pusherAuthEndpoint: env['COMM_PIPE_PUSHER_AUTH_ENDPOINT'] ?? kDefaultPusherAuthEndpoint,
      apiUserAgentPrefix: env['COMM_PIPE_API_USER_AGENT_PREFIX'] ?? kDefaultApiUserAgentPrefix,
      appVersion: env['COMM_PIPE_APP_VERSION'] ?? kDefaultAppVersion,
      buildNumber: env['COMM_PIPE_BUILD_NUMBER'] ?? kDefaultBuildNumber,
      mtlsSecret: env['COMM_PIPE_MTLS_SECRET'] ?? kDefaultMtlsSecret,
      activityTimeoutMs: int.tryParse(env['COMM_PIPE_ACTIVITY_TIMEOUT_MS'] ?? '') ?? kDefaultActivityTimeoutMs,
      pongTimeoutMs: int.tryParse(env['COMM_PIPE_PONG_TIMEOUT_MS'] ?? '') ?? kDefaultPongTimeoutMs,
      connectionTimeoutSeconds: int.tryParse(env['COMM_PIPE_CONNECTION_TIMEOUT_SECONDS'] ?? '') ?? kDefaultConnectionTimeoutSeconds,
      ackTimeoutSeconds: int.tryParse(env['COMM_PIPE_ACK_TIMEOUT_SECONDS'] ?? '') ?? kDefaultAckTimeoutSeconds,
      receiveTimeoutSeconds: int.tryParse(env['COMM_PIPE_RECEIVE_TIMEOUT_SECONDS'] ?? '') ?? kDefaultReceiveTimeoutSeconds,
      testAccounts: parseTestAccountPool(env['COMM_PIPE_TEST_ACCOUNTS']),
      allowRegistration: env['COMM_PIPE_ALLOW_REGISTER'] == '1',
    );
  }

  /// Device wire addresses use ::, while Pusher channel suffixes use a dot.
  String destinationFor(RegisteredIdentity identity) =>
      _routingAddress(identity.publicAddress, identity.installationToken, separator: '::');

  String inboundChannelName(String publicAddress, String? installationToken) =>
      defaultChannelName(_routingAddress(publicAddress, installationToken, separator: '.'));

  String _routingAddress(String publicAddress, String? installationToken, {required String separator}) {
    if (!multiDeviceSendEnabled) return publicAddress;
    if (publicAddress.isEmpty || installationToken == null || installationToken.isEmpty) {
      throw StateError('Device routing requires the address and installation token from the same enrollment.');
    }
    return '$publicAddress$separator$installationToken';
  }

  /// The request that signs in to pool account [slot] (`/v3/restore`, the
  /// account's own installation token), or, with no pool and
  /// [allowRegistration], registers a fresh account. Throws a [StateError]
  /// otherwise rather than register on whatever backend [baseUrl] names.
  RegistrationRequest requestForSlot(int slot) {
    if (testAccounts.isNotEmpty) {
      if (slot >= testAccounts.length) {
        throw StateError('COMM_PIPE_TEST_ACCOUNTS holds ${testAccounts.length} accounts; this suite needs at least ${slot + 1}');
      }
      final TestAccount account = testAccounts[slot];
      return RegistrationRequest(
        mode: TokenRegistrationMode.restore,
        baseUrl: baseUrl,
        publicAddress: account.publicAddress,
        privateKey: account.privateKey,
        installationToken: account.installationToken,
        deviceName: kTestAccountDeviceName,
        apiUserAgentPrefix: apiUserAgentPrefix,
        appVersion: appVersion,
        buildNumber: buildNumber,
        mtlsSecret: mtlsSecret,
      );
    }
    if (allowRegistration) {
      return RegistrationRequest(
        baseUrl: baseUrl,
        generateWallet: true,
        apiUserAgentPrefix: apiUserAgentPrefix,
        appVersion: appVersion,
        buildNumber: buildNumber,
        mtlsSecret: mtlsSecret,
      );
    }
    throw StateError(
      'No test accounts: set COMM_PIPE_TEST_ACCOUNTS (see tools/provision_test_accounts.dart), '
      'or COMM_PIPE_ALLOW_REGISTER=1 against a dev server only. The live suites no longer '
      'register accounts by default: on production each one reads as a real sign-up (AM-3361).',
    );
  }

  /// Signs in (or registers, see [requestForSlot]) the identity in [slot].
  ///
  /// A pool account is then drained ([drainLeftovers]): an earlier run that was
  /// cancelled mid-burst can leave up to a thousand messages queued for it, and
  /// the suite's own receive and drain budgets must not be spent on them.
  Future<RegisteredIdentity> enrollIdentity(int slot, {required String label}) async {
    const RegistrationHelper helper = RegistrationHelper();
    final RegisteredIdentity identity = await helper.registerIdentity(requestForSlot(slot), logger: verboseLogs ? logRegistration : null);
    expectRegisteredIdentityNotEmpty(identity, label: label);
    if (testAccounts.isNotEmpty) await drainLeftovers(identity, label: label);
    return identity;
  }

  /// Connects [identity] on a throwaway store, takes whatever the server still
  /// holds for it until nothing new arrives for [quiet], acknowledges it, and
  /// disconnects. Best effort: a slow drain is logged, never failed, since the
  /// suite's run_id filter keeps its counts right either way.
  Future<void> drainLeftovers(
    RegisteredIdentity identity, {
    required String label,
    Duration firstWait = const Duration(seconds: 5),
    Duration quiet = const Duration(seconds: 3),
    Duration cap = const Duration(minutes: 5),
  }) async {
    final Directory dir = await Directory.systemTemp.createTemp('comm_pipe_drain_');
    final String dbPath = '${dir.path}/drain.sqlite';
    final CommRxDriver driver = CommRxDriver(
      config: buildPipeConfig(
        logTag: 'drain_$label',
        dbPath: dbPath,
        walletpub: identity.publicAddress,
        authBearerToken: identity.accessToken,
        installationToken: identity.installationToken,
        config: this,
      ),
    );
    int seen = 0;
    final StreamSubscription<Envelope> sub = driver.envelopes.listen((_) => seen++);
    try {
      await driver.start();
      await driver.waitForConnection(timeout: Duration(seconds: connectionTimeoutSeconds));
      final DateTime deadline = DateTime.now().add(cap);
      await Future<void>.delayed(firstWait);
      int last = -1;
      while (seen != last && DateTime.now().isBefore(deadline)) {
        last = seen;
        await Future<void>.delayed(quiet);
      }
      await drainAll(<({String path, String label})>[(path: dbPath, label: 'drain_$label')], bestEffort: true);
      if (seen > 0) print('[$label] drained $seen leftover envelope(s) queued by an earlier run');
    } catch (e) {
      print('[$label] leftover drain failed (continuing): $e');
    } finally {
      await sub.cancel();
      await driver.shutdown();
      driver.dispose();
      if (await dir.exists()) await dir.delete(recursive: true);
    }
  }
}

/// A fresh id the suite stamps on every payload it sends (`run_id`), so a
/// receiver counts this run's messages only: the pool accounts are reused, so
/// a previous run's undelivered messages can still be queued for them.
String newTestRunId() => '${DateTime.now().microsecondsSinceEpoch}-${Random.secure().nextInt(1 << 32)}';

/// Whether [envelope] carries this run's [runId].
bool isFromRun(Envelope envelope, String runId) => envelope.payload['run_id'] == runId;

CommPipeConfig buildPipeConfig({
  required String logTag,
  required String dbPath,
  required String walletpub,
  required String authBearerToken,
  String? installationToken,
  required LiveIntegrationConfig config,
  bool deleteExistingDb = true,
  LogLevel? maxLogLevel,
}) {
  final LogLevel effectiveLogLevel = maxLogLevel ?? (config.verboseLogs ? LogLevel.debug : LogLevel.warn);

  return CommPipeConfig(
    logTag: logTag,
    commConfig: CommConfig(
      common: CommonCommCliConfig(host: config.pusherHost, walletpub: walletpub, authBearerToken: authBearerToken),
      dbPath: dbPath,
      outboundEndpoint: config.outboundEndpoint,
    ),
    pusherConfig: CommonPusherCliConfig(
      scheme: config.pusherScheme,
      port: config.pusherPort,
      key: config.pusherKey,
      channelName: config.inboundChannelName(walletpub, installationToken),
      isPrivateChannel: true,
      authEndpoint: config.pusherAuthEndpoint,
      activityTimeoutMs: config.activityTimeoutMs,
      pongTimeoutMs: config.pongTimeoutMs,
      waitTimeoutSeconds: config.connectionTimeoutSeconds,
    ),
    maxLogLevel: effectiveLogLevel,
    deleteExistingDb: deleteExistingDb,
  );
}

void logRegistration(String message, [Map<String, dynamic>? details]) {
  if (details == null) {
    print('[registration] $message');
    return;
  }
  print('[registration] $message: $details');
}

void expectRegisteredIdentityNotEmpty(RegisteredIdentity identity, {required String label}) {
  expect(identity.publicAddress, isNotEmpty, reason: '[$label] publicAddress');
  expect(identity.privateKey, isNotEmpty, reason: '[$label] privateKey');
  expect(identity.username, isNotEmpty, reason: '[$label] username');
  expect(identity.accessToken, isNotEmpty, reason: '[$label] accessToken');
}

/// Polls the sqlite store at [dbPath] until both `cp_outbound_events` and
/// `cp_inbound_events` are empty, then returns. Throws [TimeoutException] if
/// the queues don't drain within [timeout].
///
/// Call this while the pipe is still running so its periodic processQueue
/// timer can drain trailing events between polls.
/// PRD-234 (2026-07-26) — progress-aware, mirroring [waitWithProgress]:
/// [timeout] is a NO-PROGRESS budget (fails only when the combined
/// outbound+inbound count stops shrinking for that long), and
/// [absoluteTimeout] is the hard cap. The old flat 60 s deadline flaked
/// against the live dev server whenever a large-but-healthy drain (e.g.
/// the 2000-row offline fan-out) was steady but slow — CI captures
/// 2026-07-21 / 2026-07-26 show alternating pass/fail on identical code.
/// A genuinely stuck queue still fails in [timeout].
///
/// [settle] requires the queues to stay empty for that long before returning
/// so a late ACK burst after a momentary 0/0 does not race cleanup asserts.
/// Transient SQLite busy/`null` reads do **not** burn the no-progress budget.
Future<void> waitForQueueDrain(
  String dbPath, {
  required String label,
  Duration timeout = const Duration(seconds: 60),
  Duration pollInterval = const Duration(milliseconds: 500),
  Duration absoluteTimeout = const Duration(minutes: 5),
  Duration settle = const Duration(seconds: 2),
}) async {
  // Peer DBs are only created when that driver starts. A mid-test abort before
  // e.g. offline receiver-2 starts must not burn the absoluteTimeout on a
  // missing file (and must not let teardown mask the real failure).
  if (!File(dbPath).existsSync()) {
    print('[$label] queue drain skipped — sqlite missing at $dbPath');
    return;
  }

  final start = DateTime.now();
  var noProgressDeadline = start.add(timeout);
  int? lastTotal;
  DateTime? emptySince;

  while (true) {
    if (!File(dbPath).existsSync()) {
      print('[$label] queue drain stopped — sqlite disappeared at $dbPath');
      return;
    }
    final counts = _readQueueCounts(dbPath);
    final now = DateTime.now();

    if (counts != null && counts.outbound == 0 && counts.inbound == 0) {
      emptySince ??= now;
      if (now.difference(emptySince) >= settle) return;
      // Empty but not yet settled — keep polling without burning no-progress.
      await Future<void>.delayed(pollInterval);
      continue;
    }
    emptySince = null;

    // Unreadable (busy/WAL race): keep waiting; do not treat as stalled.
    if (counts == null) {
      if (now.difference(start) > absoluteTimeout) {
        throw TimeoutException(
          '[$label] queue drain exceeded the ${absoluteTimeout.inMinutes}m hard cap '
          '(outbound=?, inbound=?)',
          absoluteTimeout,
        );
      }
      await Future<void>.delayed(pollInterval);
      continue;
    }

    final int total = counts.outbound + counts.inbound;
    if (lastTotal == null || total < lastTotal) {
      lastTotal = total;
      noProgressDeadline = now.add(timeout);
    }

    if (now.isAfter(noProgressDeadline)) {
      throw TimeoutException(
        '[$label] queue drain stalled — no progress for ${timeout.inSeconds}s '
        '(outbound=${counts.outbound}, inbound=${counts.inbound})',
        timeout,
      );
    }
    if (now.difference(start) > absoluteTimeout) {
      throw TimeoutException(
        '[$label] queue drain exceeded the ${absoluteTimeout.inMinutes}m hard cap '
        '(outbound=${counts.outbound}, inbound=${counts.inbound})',
        absoluteTimeout,
      );
    }
    await Future<void>.delayed(pollInterval);
  }
}

/// PRD-235 — "drained" means every event reached its NEXT HOP, not that every
/// ACK round-tripped. Counting *all* rows made these live tests demand 100 %
/// ack delivery and flake whenever best-effort realtime dropped a frame
/// (a `message_ack` the server accepted but never pushed back leaves the
/// sender's row lingering). So count only work still IN FLIGHT:
///   - outbound `PENDING` = not yet accepted by the server (`SUBMITTED` rows are
///     delivered-to-server, awaiting the recipient's ack — not loss);
///   - inbound `PENDING`/`PROCESSING` = not yet dispatched to the app
///     (`PROCESSED`/`ACKED` are dispatched-awaiting-sweep; `FAILED` is a
///     terminal quarantine — both are handled, not undelivered).
/// Genuine loss is still caught by each test's own received-count assertions.
({int outbound, int inbound})? _readQueueCounts(String dbPath) {
  // Live drains race the driver's WAL writer; a single busy open used to
  // surface as `outbound=?, inbound=?` and burn the whole no-progress budget.
  const int maxAttempts = 5;
  for (int attempt = 0; attempt < maxAttempts; attempt++) {
    try {
      final db = sqlite.sqlite3.open(dbPath, mode: sqlite.OpenMode.readOnly);
      try {
        db.execute('PRAGMA busy_timeout = 2000;');
        final outbound =
            (db.select('SELECT COUNT(*) AS count FROM cp_outbound_events WHERE status = ?', <Object?>['PENDING']).first['count'] as int?) ??
            0;
        final inbound =
            (db.select('SELECT COUNT(*) AS count FROM cp_inbound_events WHERE status IN (?, ?)', <Object?>[
                  'PENDING',
                  'PROCESSING',
                ]).first['count']
                as int?) ??
            0;
        return (outbound: outbound, inbound: inbound);
      } finally {
        db.dispose();
      }
    } catch (_) {
      if (attempt == maxAttempts - 1) return null;
    }
    sleep(const Duration(milliseconds: 100));
  }
  return null;
}

/// Drain multiple sqlite stores in parallel via [waitForQueueDrain].
///
/// Must be called BEFORE drivers shut down so each store's periodic
/// processQueue / batch timer can finish flushing any trailing events.
///
/// Pass an empty list to no-op. When [bestEffort] is true, per-store drain
/// failures are logged and swallowed so one stuck peer cannot abort the
/// rest of teardown (and so late-ACK races do not fail an already-proven
/// delivery assertion).
Future<void> drainAll(
  List<({String path, String label})> stores, {
  Duration timeout = const Duration(seconds: 60),
  Duration absoluteTimeout = const Duration(minutes: 5),
  bool bestEffort = false,
}) async {
  if (stores.isEmpty) return;
  await Future.wait(
    stores.map((s) async {
      try {
        await waitForQueueDrain(s.path, label: s.label, timeout: timeout, absoluteTimeout: absoluteTimeout);
      } catch (e) {
        if (!bestEffort) rethrow;
        print('[${s.label}] best-effort drain incomplete: $e');
      }
    }),
    eagerError: !bestEffort,
  );
}

/// Waits until [done] completes, while monitoring [progress] for forward
/// movement.
///
/// Fails fast with a [TimeoutException] when:
/// - [progress] hasn't increased for [noProgressTimeout] (stuck), or
/// - the total elapsed time exceeds [absoluteTimeout] (hard cap).
///
/// This replaces simple `Future.timeout(...)` waits in receiver-side gates so
/// slow-but-steady catch-up doesn't fail the test, while a truly stuck
/// receiver fails quickly with a clear "stuck at X" error.
Future<void> waitWithProgress({
  required Future<void> done,
  required int Function() progress,
  required String label,
  Duration noProgressTimeout = const Duration(seconds: 60),
  Duration absoluteTimeout = const Duration(minutes: 30),
  Duration pollInterval = const Duration(milliseconds: 250),
}) async {
  final Stopwatch overall = Stopwatch()..start();
  int lastProgress = progress();
  Duration lastChange = overall.elapsed;
  bool settled = false;

  // Mark settled on both completion and error; the caller still sees any
  // error from [done] via the trailing `await done` below.
  unawaited(
    done.then<void>(
      (_) {
        settled = true;
      },
      onError: (Object _, StackTrace __) {
        settled = true;
      },
    ),
  );

  while (!settled) {
    if (overall.elapsed >= absoluteTimeout) {
      throw TimeoutException(
        '[$label] absolute timeout after ${absoluteTimeout.inSeconds}s '
        '(progress=$lastProgress)',
        absoluteTimeout,
      );
    }
    final int current = progress();
    if (current != lastProgress) {
      lastProgress = current;
      lastChange = overall.elapsed;
    } else if (overall.elapsed - lastChange >= noProgressTimeout) {
      throw TimeoutException(
        '[$label] no progress for ${noProgressTimeout.inSeconds}s '
        '(stuck at $lastProgress)',
        noProgressTimeout,
      );
    }
    await Future<void>.delayed(pollInterval);
  }

  await done;
}

void expectQueueTablesEmpty(String dbPath, {required String label, bool requireInboundEmpty = true}) {
  final File dbFile = File(dbPath);
  if (!dbFile.existsSync()) {
    // Driver never opened this store (test aborted earlier). Do not fail
    // teardown — that would mask the original assertion/timeout.
    print('[$label] sqlite missing at $dbPath — skipping empty-queue assert');
    return;
  }

  // PRD-235 — assert no work still IN FLIGHT (outbound not-yet-submitted,
  // inbound not-yet-dispatched), mirroring _readQueueCounts / waitForQueueDrain.
  // A SUBMITTED-awaiting-ack outbound row or a dispatched/quarantined inbound
  // row is handled, not loss; requiring the tables to be literally empty
  // demanded 100 % ack round-trip and flaked on any best-effort-realtime drop.
  // Genuine loss is caught by each test's own received-count assertions.
  //
  // Teardown may pass [requireInboundEmpty]=false: after delivery asserts
  // already passed, a residual burst of late `message_ack` frames on the
  // sender is best-effort realtime noise, not undelivered content.
  final counts = _readQueueCounts(dbPath);
  expect(counts, isNotNull, reason: '[$label] could not read queue counts at $dbPath');
  expect(counts!.outbound, 0, reason: '[$label] expected no outbound events still in flight (PENDING)');
  if (requireInboundEmpty) {
    expect(counts.inbound, 0, reason: '[$label] expected no inbound events still in flight (PENDING/PROCESSING)');
  } else if (counts.inbound > 0) {
    print('[$label] residual inbound in-flight=${counts.inbound} allowed at teardown');
  }
}
