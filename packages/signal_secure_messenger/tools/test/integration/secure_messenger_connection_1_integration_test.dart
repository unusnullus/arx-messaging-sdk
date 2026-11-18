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
    'live: connection-1 receiver stop/start mid-stream, 200 encrypted messages',
    () async {
      const int phaseMessageCount = 100;
      const int totalMessageCount = 200;
      final Directory tempDir = await Directory.systemTemp.createTemp('ssm_conn1_');

      SecSendSession? txSession;
      SecSendSession? rxSession;
      StreamSubscription<Envelope>? rxSub;

      try {
        txSession = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/tx.sqlite',
          log: config.verboseLogs ? (String m) => print('[tx] $m') : null,
        );
        assertSessionIdentity(txSession, label: 'sender');

        rxSession = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/rx.sqlite',
          log: config.verboseLogs ? (String m) => print('[rx] $m') : null,
        );
        assertSessionIdentity(rxSession, label: 'receiver');

        final List<Envelope> rxEnvelopes = <Envelope>[];
        int rxTarget = phaseMessageCount;
        Completer<void> rxDone = Completer<void>();

        void onEnvelope(Envelope e) {
          if (e.type == EventType.commPipeAck) {
            return;
          }
          if (isDirectMessageEnvelope(e)) {
            rxEnvelopes.add(e);
            if (rxEnvelopes.length >= rxTarget && !rxDone.isCompleted) {
              rxDone.complete();
            }
          }
        }

        rxSub = rxSession.messenger.on(EventChannel.message).listen(onEnvelope);
        await startAndWaitConnected(rxSession, config);
        await startAndWaitConnected(txSession, config);

        final List<SendTicket> phase1Tickets = <SendTicket>[];
        for (int i = 0; i < phaseMessageCount; i++) {
          final Map<String, SendTicket> m = await txSession.messenger.send(
            type: ToolEventTypes.directMessage,
            payload: <String, dynamic>{'msg_index': i, 'sent_at_ms': DateTime.now().millisecondsSinceEpoch},
            recipients: <String>[rxSession.publicAddress],
          );
          phase1Tickets.add(m[rxSession.publicAddress]!);
          if (i > 0 && i % 50 == 0) {
            await txSession.messenger.flush();
          }
        }
        await txSession.messenger.flush();

        final Duration ackTimeout = Duration(seconds: config.ackTimeoutSeconds);
        await Future.wait(phase1Tickets.map((SendTicket t) => t.waitFor(EventStatus.delivered, timeout: ackTimeout)));

        await rxDone.future.timeout(
          Duration(seconds: config.receiveTimeoutSeconds),
          onTimeout: () => fail('phase1: got ${rxEnvelopes.length}/$phaseMessageCount'),
        );
        expect(rxEnvelopes, hasLength(phaseMessageCount));

        await rxSub.cancel();
        rxSub = null;
        rxSession.messenger.stop();
        await Future<void>.delayed(const Duration(seconds: 3));

        final List<SendTicket> phase2Tickets = <SendTicket>[];
        for (int i = phaseMessageCount; i < totalMessageCount; i++) {
          final Map<String, SendTicket> m = await txSession.messenger.send(
            type: ToolEventTypes.directMessage,
            payload: <String, dynamic>{'msg_index': i, 'sent_at_ms': DateTime.now().millisecondsSinceEpoch},
            recipients: <String>[rxSession.publicAddress],
          );
          phase2Tickets.add(m[rxSession.publicAddress]!);
          if (i % 50 == 0) {
            await txSession.messenger.flush();
          }
        }
        await txSession.messenger.flush();

        rxTarget = totalMessageCount;
        rxDone = Completer<void>();
        rxSub = rxSession.messenger.on(EventChannel.message).listen(onEnvelope);

        await rxSession.messenger.start();
        await rxSession.messenger.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));

        const Duration reconnectCatchUp = Duration(minutes: 3);
        await Future.wait(phase2Tickets.map((SendTicket t) => t.waitFor(EventStatus.delivered, timeout: reconnectCatchUp)));

        await rxDone.future.timeout(reconnectCatchUp, onTimeout: () => fail('catch-up: got ${rxEnvelopes.length}/$totalMessageCount'));

        final Set<int> unique = rxEnvelopes.map((Envelope e) => e.payload['msg_index'] as int).toSet();
        expect(unique.length, totalMessageCount);
        expect(unique, containsAll(List<int>.generate(totalMessageCount, (int i) => i)));

        try {
          await waitForQueueDrain('${tempDir.path}/tx.sqlite', label: 'tx');
        } catch (_) {}

        await rxSub.cancel();
        rxSub = null;
        await shutdownSession(txSession);
        txSession = null;
        await shutdownSession(rxSession);
        rxSession = null;

        expectQueueTablesEmpty('${tempDir.path}/tx.sqlite', label: 'tx');
        expectQueueTablesEmpty('${tempDir.path}/rx.sqlite', label: 'rx');
      } finally {
        await rxSub?.cancel();
        try {
          await waitForQueueDrain('${tempDir.path}/tx.sqlite', label: 'tx-finally');
        } catch (_) {}
        if (txSession != null) {
          await shutdownSession(txSession);
        }
        if (rxSession != null) {
          await shutdownSession(rxSession);
        }
        if (await tempDir.exists()) {
          await tempDir.delete(recursive: true);
        }
      }
    },
    skip: config.skipUnlessEnabled,
    timeout: const Timeout(Duration(minutes: 10)),
  );
}
