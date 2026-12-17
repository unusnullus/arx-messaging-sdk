// ignore_for_file: avoid_print

import 'dart:async';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' hide CommPipeConfig;
import 'package:test/test.dart';

import '../../drivers/comm_rx_driver.dart';
import '../../drivers/comm_tx_driver.dart';
import '../../utils/tool_event_types.dart';
import '../config/live_integration_config.dart';

void main() {
  final config = LiveIntegrationConfig.fromEnvironment();
  final String? skipReason = config.enabled ? null : 'Set COMM_PIPE_RUN_LIVE_INTEGRATION=1 to enable live TX->RX integration test.';

  test(
    'comm_tx -> comm_rx in-process integration flow',
    () async {
      final Directory tempDir = await Directory.systemTemp.createTemp('comm_pipe_rx_tx_integration_');

      CommRxDriver? rxDriver;
      CommTxDriver? txDriver;
      StreamSubscription<Envelope>? rxSub;
      String? rxDbPath;
      String? txDbPath;

      final String runId = newTestRunId();

      try {
        final receiver = await config.enrollIdentity(0, label: 'receiver');

        final sender = await config.enrollIdentity(1, label: 'sender');

        rxDbPath = '${tempDir.path}/rx.sqlite';
        txDbPath = '${tempDir.path}/tx.sqlite';

        final rxPipeConfig = buildPipeConfig(
          logTag: 'comm_rx_test',
          dbPath: rxDbPath,
          walletpub: receiver.publicAddress,
          authBearerToken: receiver.accessToken,
          installationToken: receiver.installationToken,
          config: config,
        );

        final txPipeConfig = buildPipeConfig(
          logTag: 'comm_tx_test',
          dbPath: txDbPath,
          walletpub: sender.publicAddress,
          authBearerToken: sender.accessToken,
          installationToken: sender.installationToken,
          config: config,
        );

        final Completer<Envelope> receivedEnvelopeCompleter = Completer<Envelope>();

        rxDriver = CommRxDriver(config: rxPipeConfig, onLog: config.verboseLogs ? (m) => print('[rx-driver] $m') : null);
        txDriver = CommTxDriver(config: txPipeConfig, onLog: config.verboseLogs ? (m) => print('[tx-driver] $m') : null);

        rxSub = rxDriver.envelopes.listen((envelope) {
          if (!isFromRun(envelope, runId)) return;
          if (envelope.type == ToolEventTypes.directMessage && !receivedEnvelopeCompleter.isCompleted) {
            receivedEnvelopeCompleter.complete(envelope);
          }
        });

        await rxDriver.start();
        await rxDriver.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));

        await txDriver.start();
        final txResult = await txDriver.sendAndWait(
          requests: <CommTxSendRequest>[
            CommTxSendRequest(
              type: ToolEventTypes.directMessage,
              payload: <String, dynamic>{
                'run_id': runId,
                'message': 'integration-test-message',
                'sent_at_ms': DateTime.now().millisecondsSinceEpoch,
              },
              recipients: <String>[config.destinationFor(receiver)],
            ),
          ],
          ackTimeout: Duration(seconds: config.ackTimeoutSeconds),
        );

        expect(
          txResult.isSuccess,
          isTrue,
          reason:
              'TX did not reach delivered terminal state for all messages: '
              '${txResult.messages.map((m) => '${m.eventId}:${m.failureReason}').join(', ')}',
        );

        final Envelope received = await receivedEnvelopeCompleter.future.timeout(Duration(seconds: config.receiveTimeoutSeconds));

        expect(received.type, ToolEventTypes.directMessage);
        expect(received.payload, isA<Map<String, dynamic>>());
      } finally {
        await rxSub?.cancel();

        await drainAll(
          <({String path, String label})>[
            if (txDbPath != null) (path: txDbPath, label: 'tx'),
            if (rxDbPath != null) (path: rxDbPath, label: 'rx'),
          ],
          timeout: const Duration(minutes: 2),
          absoluteTimeout: const Duration(minutes: 5),
          bestEffort: true,
        );

        if (txDriver != null) {
          await txDriver.shutdown();
          txDriver.dispose();
        }
        if (rxDriver != null) {
          await rxDriver.shutdown();
          rxDriver.dispose();
        }
        if (txDbPath != null) {
          expectQueueTablesEmpty(txDbPath, label: 'tx', requireInboundEmpty: false);
        }
        if (rxDbPath != null) {
          expectQueueTablesEmpty(rxDbPath, label: 'rx', requireInboundEmpty: false);
        }
        if (await tempDir.exists()) {
          await tempDir.delete(recursive: true);
        }
      }
    },
    skip: skipReason,
    timeout: const Timeout(Duration(minutes: 4)),
  );
}
