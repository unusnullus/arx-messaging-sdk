// ignore_for_file: avoid_print

import 'dart:async';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' hide CommPipeConfig;
import 'package:test/test.dart';

import '../../drivers/comm_rx_driver.dart';
import '../../drivers/comm_tx_driver.dart';
import '../../utils/tool_event_types.dart';
import '../config/live_integration_config.dart';

const int _receiverCount = 5;
const int _messageCount = 10;

void main() {
  final config = LiveIntegrationConfig.fromEnvironment();
  final String? skipReason = config.enabled ? null : 'Set COMM_PIPE_RUN_LIVE_INTEGRATION=1 to enable live fanout integration test.';

  test(
    'comm_tx -> 5x comm_rx fanout: $_messageCount messages, $_receiverCount recipients each',
    () async {
      final Directory tempDir = await Directory.systemTemp.createTemp('comm_pipe_fanout_integration_');
      final List<CommRxDriver> rxDrivers = [];
      final List<StreamSubscription<Envelope>> rxSubs = [];
      CommTxDriver? txDriver;
      String? txDbPath;
      final List<String> rxDbPaths = [];

      final String runId = newTestRunId();

      try {
        // --- Identity registration: 1 sender + N receivers ---
        final sender = await config.enrollIdentity(0, label: 'sender');

        final List<RegisteredIdentity> receivers = [];
        for (var i = 0; i < _receiverCount; i++) {
          final receiver = await config.enrollIdentity(1 + i, label: 'receiver_$i');
          receivers.add(receiver);
        }

        final List<String> receiverAddresses = receivers.map((r) => config.destinationFor(r)).toList();

        // --- Database paths ---
        txDbPath = '${tempDir.path}/tx.sqlite';
        for (var i = 0; i < _receiverCount; i++) {
          rxDbPaths.add('${tempDir.path}/rx_$i.sqlite');
        }

        // --- Build pipe configs ---
        final txPipeConfig = buildPipeConfig(
          logTag: 'fanout_tx',
          dbPath: txDbPath,
          walletpub: sender.publicAddress,
          authBearerToken: sender.accessToken,
          installationToken: sender.installationToken,
          config: config,
        );

        txDriver = CommTxDriver(config: txPipeConfig, onLog: config.verboseLogs ? (m) => print('[tx-driver] $m') : null);

        // --- Receiver driver wiring ---
        final List<List<Envelope>> receiverEnvelopes = List.generate(_receiverCount, (_) => <Envelope>[]);
        final List<Set<int>> receiverIndices = List.generate(_receiverCount, (_) => <int>{});
        final List<Completer<void>> receiverCompleters = List.generate(_receiverCount, (_) => Completer<void>());

        for (var i = 0; i < _receiverCount; i++) {
          final rxPipeConfig = buildPipeConfig(
            logTag: 'fanout_rx_$i',
            dbPath: rxDbPaths[i],
            walletpub: receivers[i].publicAddress,
            authBearerToken: receivers[i].accessToken,
            installationToken: receivers[i].installationToken,
            config: config,
          );

          final rxDriver = CommRxDriver(config: rxPipeConfig, onLog: config.verboseLogs ? (m) => print('[rx-driver-$i] $m') : null);
          rxDrivers.add(rxDriver);

          final envelopes = receiverEnvelopes[i];
          final indices = receiverIndices[i];
          final completer = receiverCompleters[i];
          rxSubs.add(
            rxDriver.envelopes.listen((envelope) {
              if (!isFromRun(envelope, runId)) return;
              if (envelope.type != ToolEventTypes.directMessage) return;
              envelopes.add(envelope);
              indices.add(envelope.payload['msg_index'] as int);
              if (indices.length >= _messageCount && !completer.isCompleted) {
                completer.complete();
              }
            }),
          );
        }

        // --- Start all receivers, wait for connections ---
        for (final rxDriver in rxDrivers) {
          await rxDriver.start();
        }
        await Future.wait(rxDrivers.map((rx) => rx.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds))));

        // --- Start sender ---
        await txDriver.start();

        // --- Send loop ---
        final List<CommTxRunResult> allTxResults = [];

        for (var i = 0; i < _messageCount; i++) {
          final result = await txDriver.sendAndWait(
            requests: <CommTxSendRequest>[
              CommTxSendRequest(
                type: ToolEventTypes.directMessage,
                payload: <String, dynamic>{'run_id': runId, 'msg_index': i, 'sent_at_ms': DateTime.now().millisecondsSinceEpoch},
                recipients: receiverAddresses,
              ),
            ],
            ackTimeout: Duration(seconds: config.ackTimeoutSeconds),
          );
          allTxResults.add(result);
        }

        // --- Sender-side assertions ---
        expect(allTxResults, hasLength(_messageCount));
        for (var i = 0; i < _messageCount; i++) {
          expect(
            allTxResults[i].isSuccess,
            isTrue,
            reason:
                'TX message $i did not reach delivered for all recipients: '
                '${allTxResults[i].messages.map((m) => '${m.eventId}:${m.failureReason}').join(', ')}',
          );
          expect(allTxResults[i].messages, hasLength(_receiverCount), reason: 'TX message $i should produce $_receiverCount results');
        }

        final allMessageResults = allTxResults.expand((r) => r.messages).toList();
        expect(allMessageResults, hasLength(_messageCount * _receiverCount));
        for (final result in allMessageResults) {
          expect(result.success, isTrue, reason: 'eventId=${result.eventId} failed: ${result.failureReason}');
        }

        // --- Receiver-side assertions ---
        await Future.wait(<Future<void>>[
          for (var r = 0; r < _receiverCount; r++)
            waitWithProgress(
              done: receiverCompleters[r].future,
              progress: () => receiverIndices[r].length,
              noProgressTimeout: const Duration(seconds: 30),
              absoluteTimeout: Duration(seconds: config.receiveTimeoutSeconds),
              label: 'receiver_$r',
            ),
        ]);

        for (var r = 0; r < _receiverCount; r++) {
          final envelopes = receiverEnvelopes[r];
          final indices = receiverIndices[r];

          expect(
            indices,
            Set<int>.from(List.generate(_messageCount, (i) => i)),
            reason: 'receiver_$r msg_index set should cover 0..${_messageCount - 1}',
          );
          expect(
            envelopes,
            hasLength(_messageCount),
            reason: 'receiver_$r should not have received any duplicates (got ${envelopes.length})',
          );
        }
      } finally {
        for (final sub in rxSubs) {
          await sub.cancel();
        }

        await drainAll(
          <({String path, String label})>[
            if (txDbPath != null) (path: txDbPath, label: 'tx'),
            for (var i = 0; i < rxDbPaths.length; i++) (path: rxDbPaths[i], label: 'rx_$i'),
          ],
          timeout: const Duration(minutes: 2),
          absoluteTimeout: const Duration(minutes: 5),
          bestEffort: true,
        );

        if (txDriver != null) {
          await txDriver.shutdown();
          txDriver.dispose();
        }
        for (final rxDriver in rxDrivers) {
          await rxDriver.shutdown();
          rxDriver.dispose();
        }
        if (txDbPath != null) {
          expectQueueTablesEmpty(txDbPath, label: 'tx', requireInboundEmpty: false);
        }
        for (var i = 0; i < rxDbPaths.length; i++) {
          expectQueueTablesEmpty(rxDbPaths[i], label: 'rx_$i', requireInboundEmpty: false);
        }
        if (await tempDir.exists()) {
          await tempDir.delete(recursive: true);
        }
      }
    },
    // PRD-235 — retry absorbs residual best-effort-realtime timing flakes
    // (e.g. a late ack left PENDING at shutdown). The success bar is `sent`
    // (server accepted) in the driver; real delivery is asserted receiver-side.
    retry: 2,
    skip: skipReason,
    timeout: const Timeout(Duration(minutes: 8)),
  );
}
