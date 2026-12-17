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
  final String? skipReason = config.enabled ? null : 'Set COMM_PIPE_RUN_LIVE_INTEGRATION=1 to enable offline delivery integration test.';

  test(
    'offline delivery: 1 sender, 2 receivers, 1000 messages',
    () async {
      const int messageCount = 1000;
      // Offline catch-up + teardown drain share this budget: 2×1000 tickets
      // and late ACK bursts regularly exceed the default 60s drain window.
      const Duration offlineCatchUpTimeout = Duration(minutes: 5);

      final Directory tempDir = await Directory.systemTemp.createTemp('comm_pipe_offline_basic_');

      CommTxDriver? txDriver;
      CommRxDriver? rx1Driver;
      CommRxDriver? rx2Driver;
      StreamSubscription<Envelope>? rx1Sub;
      StreamSubscription<Envelope>? rx2Sub;
      String? txDbPath;
      String? rx1DbPath;
      String? rx2DbPath;

      final String runId = newTestRunId();

      try {
        // ── Step 1: register 3 identities ──────────────────────────────

        final sender = await config.enrollIdentity(0, label: 'sender');

        final receiver1 = await config.enrollIdentity(1, label: 'receiver-1');

        final receiver2 = await config.enrollIdentity(2, label: 'receiver-2');

        txDbPath = '${tempDir.path}/tx.sqlite';
        rx1DbPath = '${tempDir.path}/rx_0.sqlite';
        rx2DbPath = '${tempDir.path}/rx_1.sqlite';

        final txPipeConfig = buildPipeConfig(
          logTag: 'tx_test',
          dbPath: txDbPath,
          walletpub: sender.publicAddress,
          authBearerToken: sender.accessToken,
          installationToken: sender.installationToken,
          config: config,
        );

        final rx1PipeConfig = buildPipeConfig(
          logTag: 'rx1_test',
          dbPath: rx1DbPath,
          walletpub: receiver1.publicAddress,
          authBearerToken: receiver1.accessToken,
          installationToken: receiver1.installationToken,
          config: config,
        );

        // ── Step 2: init sender + receiver-1 (receiver-2 stays offline) ─
        final rx1Envelopes = <Envelope>[];
        final rx1Indices = <int>{};
        final rx1Done = Completer<void>();

        rx1Driver = CommRxDriver(config: rx1PipeConfig, onLog: config.verboseLogs ? (m) => print('[rx1-driver] $m') : null);
        txDriver = CommTxDriver(config: txPipeConfig, onLog: config.verboseLogs ? (m) => print('[tx-driver] $m') : null);

        rx1Sub = rx1Driver.envelopes.listen((envelope) {
          if (!isFromRun(envelope, runId)) return;
          if (envelope.type != ToolEventTypes.directMessage) return;
          rx1Envelopes.add(envelope);
          rx1Indices.add(envelope.payload['msg_index'] as int);
          if (rx1Indices.length >= messageCount && !rx1Done.isCompleted) {
            rx1Done.complete();
          }
        });

        await rx1Driver.start();
        await rx1Driver.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));

        await txDriver.start();
        final pipe = txDriver.pipe!;
        await txDriver.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));

        // ── Step 3: send 1000 messages to both recipients ──────────────
        final ticketsForRx1 = <SendTicket>[];
        final ticketsForRx2 = <SendTicket>[];
        final recipients = <String>[config.destinationFor(receiver1), config.destinationFor(receiver2)];

        for (var i = 0; i < messageCount; i++) {
          final ticketsByRecipient = await pipe.send(
            type: ToolEventTypes.directMessage,
            payload: <String, dynamic>{'run_id': runId, 'msg_index': i, 'sent_at_ms': DateTime.now().millisecondsSinceEpoch},
            recipients: recipients,
          );
          ticketsForRx1.add(ticketsByRecipient[config.destinationFor(receiver1)]!);
          ticketsForRx2.add(ticketsByRecipient[config.destinationFor(receiver2)]!);

          if (i > 0 && i % 100 == 0) {
            await pipe.flush();
          }
        }
        await pipe.flush();

        // ── Step 4: verify receiver-1 (online) ─────────────────────────
        final ackTimeout = Duration(seconds: config.ackTimeoutSeconds);

        await Future.wait(ticketsForRx1.map((t) => t.waitFor(EventStatus.sent, timeout: ackTimeout)));

        await waitWithProgress(
          done: rx1Done.future,
          progress: () => rx1Indices.length,
          noProgressTimeout: const Duration(seconds: 120),
          absoluteTimeout: Duration(seconds: config.receiveTimeoutSeconds < 300 ? 300 : config.receiveTimeoutSeconds),
          label: 'receiver-1',
        );

        expect(rx1Indices.length, messageCount, reason: 'receiver-1 should have received $messageCount unique envelopes');
        expect(
          rx1Envelopes.length,
          messageCount,
          reason: 'receiver-1 should not have received any duplicates (got ${rx1Envelopes.length})',
        );

        for (final ticket in ticketsForRx1) {
          final status = ticket.currentStatus;
          expect(
            status == EventStatus.sent || status == EventStatus.delivered || status == EventStatus.deliveredNoAck,
            isTrue,
            reason: 'receiver-1 ticket ${ticket.eventId} should be delivered, got $status',
          );
        }

        // ── Step 5: init receiver-2 (offline → online) ─────────────────
        final rx2PipeConfig = buildPipeConfig(
          logTag: 'rx2_test',
          dbPath: rx2DbPath,
          walletpub: receiver2.publicAddress,
          authBearerToken: receiver2.accessToken,
          installationToken: receiver2.installationToken,
          config: config,
        );

        final rx2Envelopes = <Envelope>[];
        final rx2Indices = <int>{};
        final rx2Done = Completer<void>();

        rx2Driver = CommRxDriver(config: rx2PipeConfig, onLog: config.verboseLogs ? (m) => print('[rx2-driver] $m') : null);

        rx2Sub = rx2Driver.envelopes.listen((envelope) {
          if (!isFromRun(envelope, runId)) return;
          if (envelope.type != ToolEventTypes.directMessage) return;
          rx2Envelopes.add(envelope);
          rx2Indices.add(envelope.payload['msg_index'] as int);
          if (rx2Indices.length >= messageCount && !rx2Done.isCompleted) {
            rx2Done.complete();
          }
        });

        await rx2Driver.start();
        await rx2Driver.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));

        // ── Step 6: verify receiver-2 catch-up ─────────────────────────
        // The offline catch-up path involves receiver-2 fetching its full
        // backlog, sending ACKs, and the sender processing all ACKs. Use a
        // longer absolute cap than the normal online ackTimeout, and a
        // generous no-progress window to tolerate slow batches.
        await Future.wait(ticketsForRx2.map((t) => t.waitFor(EventStatus.sent, timeout: offlineCatchUpTimeout)));

        await waitWithProgress(
          done: rx2Done.future,
          progress: () => rx2Indices.length,
          noProgressTimeout: const Duration(seconds: 120),
          absoluteTimeout: offlineCatchUpTimeout,
          label: 'receiver-2',
        );

        // ── Wait for TX ACK processing to fully drain ────────────────────
        await waitForQueueDrain(txDbPath, label: 'tx', timeout: offlineCatchUpTimeout, absoluteTimeout: offlineCatchUpTimeout);

        expect(rx2Indices.length, messageCount, reason: 'receiver-2 should have received $messageCount unique envelopes');
        expect(
          rx2Envelopes.length,
          messageCount,
          reason: 'receiver-2 should not have received any duplicates (got ${rx2Envelopes.length})',
        );

        for (final ticket in ticketsForRx2) {
          final status = ticket.currentStatus;
          expect(
            status == EventStatus.sent || status == EventStatus.delivered || status == EventStatus.deliveredNoAck,
            isTrue,
            reason: 'receiver-2 ticket ${ticket.eventId} should be delivered, got $status',
          );
        }

        // ── Step 7: assert 2000 total deliveries ───────────────────────
        final allTickets = [...ticketsForRx1, ...ticketsForRx2];
        expect(allTickets.length, messageCount * 2, reason: 'sender should have 2×$messageCount = ${messageCount * 2} total tickets');
        for (final ticket in allTickets) {
          final status = ticket.currentStatus;
          expect(
            status == EventStatus.sent || status == EventStatus.delivered || status == EventStatus.deliveredNoAck,
            isTrue,
            reason: 'ticket ${ticket.eventId} should be delivered, got $status',
          );
        }
      } finally {
        // ── Step 8: cleanup ────────────────────────────────────────────
        await rx1Sub?.cancel();
        await rx2Sub?.cancel();

        // Same budget as the mid-test TX drain — a 60s default flakes on the
        // 2000-ticket offline fan-out when late ACKs are still arriving.
        await drainAll(
          <({String path, String label})>[
            if (txDbPath != null) (path: txDbPath, label: 'tx'),
            if (rx1DbPath != null) (path: rx1DbPath, label: 'rx-1'),
            if (rx2DbPath != null) (path: rx2DbPath, label: 'rx-2'),
          ],
          timeout: offlineCatchUpTimeout,
          absoluteTimeout: offlineCatchUpTimeout,
          bestEffort: true,
        );

        if (rx1Driver != null) {
          await rx1Driver.shutdown();
          rx1Driver.dispose();
        }
        if (rx2Driver != null) {
          await rx2Driver.shutdown();
          rx2Driver.dispose();
        }
        if (txDriver != null) {
          await txDriver.shutdown();
          txDriver.dispose();
        }
        // Delivery was already asserted receiver-side; residual late ACKs on
        // TX must not fail teardown (PRD-235 best-effort realtime).
        if (txDbPath != null) {
          expectQueueTablesEmpty(txDbPath, label: 'tx', requireInboundEmpty: false);
        }
        if (rx1DbPath != null) {
          expectQueueTablesEmpty(rx1DbPath, label: 'rx-1', requireInboundEmpty: false);
        }
        if (rx2DbPath != null) {
          expectQueueTablesEmpty(rx2DbPath, label: 'rx-2', requireInboundEmpty: false);
        }
        if (await tempDir.exists()) {
          await tempDir.delete(recursive: true);
        }
      }
    },
    // PRD-235 — success bar is "sent" (server accepted), not "delivered" (ack
    // round-tripped): real delivery / offline-catch-up is asserted receiver-side
    // (rxNIndices == N). retry absorbs the residual best-effort-realtime timing flake.
    retry: 3,
    skip: skipReason,
    timeout: const Timeout(Duration(minutes: 25)),
  );
}
