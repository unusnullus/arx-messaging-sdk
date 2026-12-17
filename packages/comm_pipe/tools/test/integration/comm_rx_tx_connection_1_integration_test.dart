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
  final String? skipReason = config.enabled ? null : 'Set COMM_PIPE_RUN_LIVE_INTEGRATION=1 to enable connection-1 integration test.';

  test(
    'connection-1: receiver disconnect/reconnect mid-stream, 200 messages',
    () async {
      const int phaseMessageCount = 100;
      const int totalMessageCount = phaseMessageCount * 2;

      final Directory tempDir = await Directory.systemTemp.createTemp('comm_pipe_connection_1_');

      CommTxDriver? txDriver;
      CommRxDriver? rxDriver;
      StreamSubscription<Envelope>? rxSub;
      String? txDbPath;
      String? rxDbPath;

      final String runId = newTestRunId();

      try {
        // ── Step 1: register 2 identities ──────────────────────────────

        final sender = await config.enrollIdentity(0, label: 'sender');

        final receiver = await config.enrollIdentity(1, label: 'receiver');

        txDbPath = '${tempDir.path}/tx.sqlite';
        rxDbPath = '${tempDir.path}/rx.sqlite';

        final txPipeConfig = buildPipeConfig(
          logTag: 'tx_test',
          dbPath: txDbPath,
          walletpub: sender.publicAddress,
          authBearerToken: sender.accessToken,
          installationToken: sender.installationToken,
          config: config,
        );

        final rxPipeConfig = buildPipeConfig(
          logTag: 'rx_test',
          dbPath: rxDbPath,
          walletpub: receiver.publicAddress,
          authBearerToken: receiver.accessToken,
          installationToken: receiver.installationToken,
          config: config,
        );

        // ── Step 2: init sender + receiver ─────────────────────────────
        final rxEnvelopes = <Envelope>[];
        final rxIndices = <int>{};
        var rxTarget = phaseMessageCount;
        var rxDone = Completer<void>();

        rxDriver = CommRxDriver(config: rxPipeConfig, onLog: config.verboseLogs ? (m) => print('[rx-driver] $m') : null);
        txDriver = CommTxDriver(config: txPipeConfig, onLog: config.verboseLogs ? (m) => print('[tx-driver] $m') : null);

        rxSub = rxDriver.envelopes.listen((envelope) {
          if (!isFromRun(envelope, runId)) return;
          if (envelope.type != ToolEventTypes.directMessage) return;
          rxEnvelopes.add(envelope);
          rxIndices.add(envelope.payload['msg_index'] as int);
          if (rxIndices.length >= rxTarget && !rxDone.isCompleted) {
            rxDone.complete();
          }
        });

        await rxDriver.start();
        await rxDriver.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));

        await txDriver.start();
        final pipe = txDriver.pipe!;
        await txDriver.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));

        // ── Step 3: send phase-1 messages (0–99) ───────────────────────
        final phase1Tickets = <SendTicket>[];

        for (var i = 0; i < phaseMessageCount; i++) {
          final ticketsByRecipient = await pipe.send(
            type: ToolEventTypes.directMessage,
            payload: <String, dynamic>{'run_id': runId, 'msg_index': i, 'sent_at_ms': DateTime.now().millisecondsSinceEpoch},
            recipients: <String>[config.destinationFor(receiver)],
          );
          phase1Tickets.add(ticketsByRecipient[config.destinationFor(receiver)]!);

          if (i > 0 && i % 100 == 0) {
            await pipe.flush();
          }
        }
        await pipe.flush();

        // ── Step 4: verify phase-1 delivery ─────────────────────────────
        final ackTimeout = Duration(seconds: config.ackTimeoutSeconds);

        await Future.wait(phase1Tickets.map((t) => t.waitFor(EventStatus.sent, timeout: ackTimeout)));

        await waitWithProgress(
          done: rxDone.future,
          progress: () => rxIndices.length,
          // A busy live/dev server regularly pauses the realtime push for
          // well over a minute mid-batch (CI captures stuck-at-8/32).
          noProgressTimeout: const Duration(seconds: 120),
          absoluteTimeout: Duration(seconds: config.receiveTimeoutSeconds < 300 ? 300 : config.receiveTimeoutSeconds),
          label: 'receiver-phase-1',
        );

        expect(rxIndices.length, phaseMessageCount, reason: 'receiver should have received $phaseMessageCount unique phase-1 envelopes');
        expect(
          rxEnvelopes.length,
          phaseMessageCount,
          reason: 'receiver should not have received any duplicates in phase-1 (got ${rxEnvelopes.length})',
        );

        for (final ticket in phase1Tickets) {
          final status = ticket.currentStatus;
          expect(
            status == EventStatus.sent || status == EventStatus.delivered || status == EventStatus.deliveredNoAck,
            isTrue,
            reason: 'phase-1 ticket ${ticket.eventId} should be delivered, got $status',
          );
        }

        // ── Step 5: tear down receiver (simulate disconnect) ────────────
        await rxSub.cancel();
        rxSub = null;
        await rxDriver.shutdown();
        rxDriver.dispose();
        rxDriver = null;

        // Allow server to detect disconnect before phase-2 sends.
        await Future<void>.delayed(const Duration(seconds: 3));

        // ── Step 6: send phase-2 messages (100–199) ─────────────────────
        final phase2Tickets = <SendTicket>[];

        for (var i = phaseMessageCount; i < totalMessageCount; i++) {
          final ticketsByRecipient = await pipe.send(
            type: ToolEventTypes.directMessage,
            payload: <String, dynamic>{'run_id': runId, 'msg_index': i, 'sent_at_ms': DateTime.now().millisecondsSinceEpoch},
            recipients: <String>[config.destinationFor(receiver)],
          );
          phase2Tickets.add(ticketsByRecipient[config.destinationFor(receiver)]!);

          if (i > 0 && i % 100 == 0) {
            await pipe.flush();
          }
        }
        await pipe.flush();

        // ── Step 7: reconnect receiver (new driver, same DB) ────────────
        rxTarget = totalMessageCount;
        rxDone = Completer<void>();

        final rxPipeConfigReconnect = buildPipeConfig(
          logTag: 'rx_reconnect',
          dbPath: rxDbPath,
          walletpub: receiver.publicAddress,
          authBearerToken: receiver.accessToken,
          installationToken: receiver.installationToken,
          config: config,
          deleteExistingDb: false,
        );

        rxDriver = CommRxDriver(config: rxPipeConfigReconnect, onLog: config.verboseLogs ? (m) => print('[rx-driver-reconnect] $m') : null);

        rxSub = rxDriver.envelopes.listen((envelope) {
          if (!isFromRun(envelope, runId)) return;
          if (envelope.type != ToolEventTypes.directMessage) return;
          rxEnvelopes.add(envelope);
          rxIndices.add(envelope.payload['msg_index'] as int);
          if (rxIndices.length >= rxTarget && !rxDone.isCompleted) {
            rxDone.complete();
          }
        });

        await rxDriver.start();
        await rxDriver.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));

        // ── Step 8: verify phase-2 delivery + full catch-up ─────────────
        // After reconnect the receiver catches up on missed messages and
        // receives the new phase-2 batch. The full round-trip (fetch backlog
        // + ACK flow) can exceed the normal ackTimeout.
        const reconnectCatchUpTimeout = Duration(minutes: 3);

        await Future.wait(phase2Tickets.map((t) => t.waitFor(EventStatus.sent, timeout: reconnectCatchUpTimeout)));

        await waitWithProgress(
          done: rxDone.future,
          progress: () => rxIndices.length,
          noProgressTimeout: const Duration(seconds: 60),
          absoluteTimeout: reconnectCatchUpTimeout,
          label: 'receiver-reconnect',
        );

        expect(
          rxIndices.length,
          totalMessageCount,
          reason: 'receiver msg_index set should have $totalMessageCount unique values (0–${totalMessageCount - 1})',
        );
        expect(
          rxIndices,
          containsAll(List<int>.generate(totalMessageCount, (i) => i)),
          reason: 'receiver should have received every msg_index from 0 to ${totalMessageCount - 1}',
        );

        for (final ticket in phase2Tickets) {
          final status = ticket.currentStatus;
          expect(
            status == EventStatus.sent || status == EventStatus.delivered || status == EventStatus.deliveredNoAck,
            isTrue,
            reason: 'phase-2 ticket ${ticket.eventId} should be delivered, got $status',
          );
        }

        // ── Step 9: assert 200 total deliveries ─────────────────────────
        final allTickets = [...phase1Tickets, ...phase2Tickets];
        expect(allTickets.length, totalMessageCount, reason: 'sender should have $totalMessageCount total tickets');
        for (final ticket in allTickets) {
          final status = ticket.currentStatus;
          expect(
            status == EventStatus.sent || status == EventStatus.delivered || status == EventStatus.deliveredNoAck,
            isTrue,
            reason: 'ticket ${ticket.eventId} should be delivered, got $status',
          );
        }
      } finally {
        // ── Step 10: cleanup ────────────────────────────────────────────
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
    // PRD-235 — success bar is "sent" (server accepted), not "delivered" (ack
    // round-tripped): real delivery / reconnect-catch-up is asserted receiver-side
    // (rxIndices == N). retry absorbs the residual best-effort-realtime timing flake.
    retry: 3,
    skip: skipReason,
    timeout: const Timeout(Duration(minutes: 15)),
  );
}
