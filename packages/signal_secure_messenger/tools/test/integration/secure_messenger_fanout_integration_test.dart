// ignore_for_file: avoid_print

import 'dart:async';
import 'dart:io';

import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

import '../../utils/sec_bootstrap.dart';
import '../../utils/tool_event_types.dart';
import 'integration_helpers.dart';
import 'live_integration_config.dart';

const int _receiverCount = 5;
const int _messageCount = 10;

void main() {
  final LiveIntegrationConfig config = LiveIntegrationConfig.fromEnvironment();

  test(
    'live: fanout 1 sender → $_receiverCount receivers × $_messageCount encrypted messages',
    () async {
      final Directory tempDir = await Directory.systemTemp.createTemp('ssm_fanout_');

      SecSendSession? txSession;
      final List<SecSendSession> rxSessions = <SecSendSession>[];
      final List<StreamSubscription<Envelope>> rxSubs = <StreamSubscription<Envelope>>[];

      try {
        txSession = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/tx.sqlite',
          log: config.verboseLogs ? (String m) => print('[tx] $m') : null,
        );
        assertSessionIdentity(txSession, label: 'sender');
        await startAndWaitConnected(txSession, config);

        final List<List<Envelope>> perReceiver = List<List<Envelope>>.generate(_receiverCount, (_) => <Envelope>[]);
        final List<Completer<void>> done = List<Completer<void>>.generate(_receiverCount, (_) => Completer<void>());

        for (int i = 0; i < _receiverCount; i++) {
          final SecSendSession rx = await bootstrapSession(
            config: config,
            dbPath: '${tempDir.path}/rx_$i.sqlite',
            log: config.verboseLogs ? (String m) => print('[rx-$i] $m') : null,
          );
          assertSessionIdentity(rx, label: 'receiver_$i');
          rxSessions.add(rx);
          await startAndWaitConnected(rx, config);

          final List<Envelope> buf = perReceiver[i];
          final Completer<void> c = done[i];
          rxSubs.add(
            rx.messenger.on(EventChannel.message).listen((Envelope e) {
              if (e.type == EventType.commPipeAck) {
                return;
              }
              if (isDirectMessageEnvelope(e)) {
                buf.add(e);
                if (buf.length >= _messageCount && !c.isCompleted) {
                  c.complete();
                }
              }
            }),
          );
        }

        final List<String> addresses = rxSessions.map((SecSendSession s) => s.publicAddress).toList();

        final List<SendTicket> allTickets = <SendTicket>[];

        for (int i = 0; i < _messageCount; i++) {
          final Map<String, SendTicket> tickets = await txSession.messenger.send(
            type: ToolEventTypes.directMessage,
            payload: <String, dynamic>{'msg_index': i, 'sent_at_ms': DateTime.now().millisecondsSinceEpoch},
            recipients: addresses,
          );
          expect(tickets, hasLength(_receiverCount));
          for (final String addr in addresses) {
            allTickets.add(tickets[addr]!);
          }
          await txSession.messenger.flush();
        }

        await Future.wait(
          allTickets.map((SendTicket t) => t.waitFor(EventStatus.delivered, timeout: Duration(seconds: config.ackTimeoutSeconds))),
        );

        await Future.wait(done.map((Completer<void> c) => c.future)).timeout(
          Duration(seconds: config.receiveTimeoutSeconds),
          onTimeout: () {
            final List<int> counts = perReceiver.map((List<Envelope> e) => e.length).toList();
            fail('receiver fanout timeout; counts=$counts');
          },
        );

        for (int r = 0; r < _receiverCount; r++) {
          expect(perReceiver[r], hasLength(_messageCount));
          final Set<int> indices = perReceiver[r].map((Envelope e) => e.payload['msg_index'] as int).toSet();
          expect(indices, Set<int>.from(List<int>.generate(_messageCount, (int i) => i)));
        }

        await waitForQueueDrain('${tempDir.path}/tx.sqlite', label: 'tx');

        for (final StreamSubscription<Envelope> s in rxSubs) {
          await s.cancel();
        }
        rxSubs.clear();

        await shutdownSession(txSession);
        txSession = null;

        for (final SecSendSession rx in rxSessions) {
          await shutdownSession(rx);
        }
        rxSessions.clear();

        expectQueueTablesEmpty('${tempDir.path}/tx.sqlite', label: 'tx');
        for (int i = 0; i < _receiverCount; i++) {
          expectQueueTablesEmpty('${tempDir.path}/rx_$i.sqlite', label: 'rx_$i');
        }
      } finally {
        for (final StreamSubscription<Envelope> s in rxSubs) {
          await s.cancel();
        }
        if (txSession != null) {
          await shutdownSession(txSession);
        }
        for (final SecSendSession rx in rxSessions) {
          await shutdownSession(rx);
        }
        if (await tempDir.exists()) {
          await tempDir.delete(recursive: true);
        }
      }
    },
    skip: config.skipUnlessEnabled,
    timeout: const Timeout(Duration(minutes: 8)),
  );
}
