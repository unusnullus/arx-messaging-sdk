// ignore_for_file: avoid_print

import 'dart:async';
import 'dart:io';

import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

import '../../utils/sec_bootstrap.dart';
import '../../utils/tool_event_types.dart';
import 'integration_helpers.dart';
import 'live_integration_config.dart';

void main() {
  final LiveIntegrationConfig config = LiveIntegrationConfig.fromEnvironment();

  test(
    'live: offline delivery 1 sender, 2 receivers, 1000 encrypted messages',
    () async {
      const int messageCount = 1000;
      final Directory tempDir = await Directory.systemTemp.createTemp('ssm_offline_');

      SecSendSession? txSession;
      SecSendSession? rx1Session;
      SecSendSession? rx2Session;
      StreamSubscription<Envelope>? rx1Sub;
      StreamSubscription<Envelope>? rx2Sub;

      try {
        txSession = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/tx.sqlite',
          log: config.verboseLogs ? (String m) => print('[tx] $m') : null,
        );
        assertSessionIdentity(txSession, label: 'sender');

        rx1Session = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/rx_0.sqlite',
          log: config.verboseLogs ? (String m) => print('[rx1] $m') : null,
        );
        assertSessionIdentity(rx1Session, label: 'receiver-1');

        rx2Session = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/rx_1.sqlite',
          log: config.verboseLogs ? (String m) => print('[rx2] $m') : null,
        );
        assertSessionIdentity(rx2Session, label: 'receiver-2');

        final List<Envelope> rx1Envelopes = <Envelope>[];
        final Completer<void> rx1Done = Completer<void>();

        rx1Sub = rx1Session.messenger.on(EventChannel.message).listen((Envelope e) {
          if (e.type == EventType.commPipeAck) {
            return;
          }
          if (isDirectMessageEnvelope(e)) {
            rx1Envelopes.add(e);
            if (rx1Envelopes.length >= messageCount && !rx1Done.isCompleted) {
              rx1Done.complete();
            }
          }
        });

        await startAndWaitConnected(rx1Session, config);
        await startAndWaitConnected(txSession, config);

        final List<SendTicket> ticketsRx1 = <SendTicket>[];
        final List<SendTicket> ticketsRx2 = <SendTicket>[];
        final List<String> recipients = <String>[rx1Session.publicAddress, rx2Session.publicAddress];

        for (int i = 0; i < messageCount; i++) {
          final Map<String, SendTicket> byRecipient = await txSession.messenger.send(
            type: ToolEventTypes.directMessage,
            payload: <String, dynamic>{'msg_index': i, 'sent_at_ms': DateTime.now().millisecondsSinceEpoch},
            recipients: recipients,
          );
          ticketsRx1.add(byRecipient[rx1Session.publicAddress]!);
          ticketsRx2.add(byRecipient[rx2Session.publicAddress]!);
          if (i > 0 && i % 100 == 0) {
            await txSession.messenger.flush();
          }
        }
        await txSession.messenger.flush();

        final Duration ackTimeout = Duration(seconds: config.ackTimeoutSeconds);
        await Future.wait(ticketsRx1.map((SendTicket t) => t.waitFor(EventStatus.delivered, timeout: ackTimeout)));

        await rx1Done.future.timeout(
          Duration(seconds: config.receiveTimeoutSeconds),
          onTimeout: () => fail('rx1 timeout; got ${rx1Envelopes.length}/$messageCount'),
        );
        expect(rx1Envelopes, hasLength(messageCount));

        final List<Envelope> rx2Envelopes = <Envelope>[];
        final Completer<void> rx2Done = Completer<void>();

        rx2Sub = rx2Session.messenger.on(EventChannel.message).listen((Envelope e) {
          if (e.type == EventType.commPipeAck) {
            return;
          }
          if (isDirectMessageEnvelope(e)) {
            rx2Envelopes.add(e);
            if (rx2Envelopes.length >= messageCount && !rx2Done.isCompleted) {
              rx2Done.complete();
            }
          }
        });

        await startAndWaitConnected(rx2Session, config);

        const Duration offlineCatchUpTimeout = Duration(minutes: 5);
        await Future.wait(ticketsRx2.map((SendTicket t) => t.waitFor(EventStatus.delivered, timeout: offlineCatchUpTimeout)));

        await rx2Done.future.timeout(offlineCatchUpTimeout, onTimeout: () => fail('rx2 timeout; got ${rx2Envelopes.length}/$messageCount'));
        expect(rx2Envelopes, hasLength(messageCount));

        final List<SendTicket> allTickets = <SendTicket>[...ticketsRx1, ...ticketsRx2];
        expect(allTickets, hasLength(messageCount * 2));
        for (final SendTicket t in allTickets) {
          final EventStatus s = t.currentStatus;
          expect(s == EventStatus.delivered || s == EventStatus.deliveredNoAck, isTrue, reason: 'ticket ${t.eventId} status=$s');
        }

        try {
          await waitForQueueDrain('${tempDir.path}/rx_0.sqlite', label: 'rx-1');
        } catch (_) {}
        try {
          await waitForQueueDrain('${tempDir.path}/rx_1.sqlite', label: 'rx-2');
        } catch (_) {}
        try {
          await waitForQueueDrain('${tempDir.path}/tx.sqlite', label: 'tx');
        } catch (_) {}

        await rx1Sub.cancel();
        await rx2Sub.cancel();
        rx1Sub = null;
        rx2Sub = null;

        await shutdownSession(rx1Session);
        rx1Session = null;
        await shutdownSession(rx2Session);
        rx2Session = null;
        await shutdownSession(txSession);
        txSession = null;

        expectQueueTablesEmpty('${tempDir.path}/tx.sqlite', label: 'tx');
        expectQueueTablesEmpty('${tempDir.path}/rx_0.sqlite', label: 'rx-1');
        expectQueueTablesEmpty('${tempDir.path}/rx_1.sqlite', label: 'rx-2');
      } finally {
        await rx1Sub?.cancel();
        await rx2Sub?.cancel();
        try {
          await waitForQueueDrain('${tempDir.path}/tx.sqlite', label: 'tx-finally');
        } catch (_) {}
        if (txSession != null) {
          await shutdownSession(txSession);
        }
        if (rx1Session != null) {
          await shutdownSession(rx1Session);
        }
        if (rx2Session != null) {
          await shutdownSession(rx2Session);
        }
        if (await tempDir.exists()) {
          await tempDir.delete(recursive: true);
        }
      }
    },
    skip: config.skipUnlessEnabled,
    timeout: const Timeout(Duration(minutes: 15)),
  );
}
