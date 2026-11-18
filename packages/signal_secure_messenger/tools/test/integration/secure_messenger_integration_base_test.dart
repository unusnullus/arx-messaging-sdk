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
    'live: encrypted direct_message sender → receiver (single message)',
    () async {
      final Directory tempDir = await Directory.systemTemp.createTemp('ssm_integration_base_');

      SecSendSession? rxSession;
      SecSendSession? txSession;
      StreamSubscription<Envelope>? rxSub;
      final Completer<Envelope> received = Completer<Envelope>();

      try {
        rxSession = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/rx.sqlite',
          log: config.verboseLogs ? (String m) => print('[rx] $m') : null,
        );
        assertSessionIdentity(rxSession, label: 'receiver');
        await startAndWaitConnected(rxSession, config);

        txSession = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/tx.sqlite',
          log: config.verboseLogs ? (String m) => print('[tx] $m') : null,
        );
        assertSessionIdentity(txSession, label: 'sender');
        await startAndWaitConnected(txSession, config);

        rxSub = rxSession.messenger.on(EventChannel.message).listen((Envelope e) {
          if (e.type == EventType.commPipeAck) {
            return;
          }
          if (isDirectMessageEnvelope(e) && !received.isCompleted) {
            received.complete(e);
          }
        });

        final Map<String, SendTicket> tickets = await txSession.messenger.send(
          type: ToolEventTypes.directMessage,
          payload: <String, dynamic>{'message': 'ssm-integration-base-plaintext', 'sent_at_ms': DateTime.now().millisecondsSinceEpoch},
          recipients: <String>[rxSession.publicAddress],
        );
        await txSession.messenger.flush();

        final SendTicket ticket = tickets[rxSession.publicAddress]!;
        await ticket.waitFor(EventStatus.delivered, timeout: Duration(seconds: config.ackTimeoutSeconds));

        final Envelope envelope = await received.future.timeout(Duration(seconds: config.receiveTimeoutSeconds));
        expect(envelope.payload['message'], 'ssm-integration-base-plaintext');

        await waitForQueueDrain('${tempDir.path}/tx.sqlite', label: 'tx');
        await shutdownSession(txSession);
        txSession = null;

        await rxSub.cancel();
        rxSub = null;
        await shutdownSession(rxSession);
        rxSession = null;

        expectQueueTablesEmpty('${tempDir.path}/tx.sqlite', label: 'tx');
        expectQueueTablesEmpty('${tempDir.path}/rx.sqlite', label: 'rx');
      } finally {
        await rxSub?.cancel();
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
    timeout: const Timeout(Duration(minutes: 4)),
  );
}
