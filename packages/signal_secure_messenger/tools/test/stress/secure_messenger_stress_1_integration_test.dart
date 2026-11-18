// ignore_for_file: avoid_print

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:crypto/crypto.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

import '../../utils/sec_bootstrap.dart';
import '../../utils/tool_event_types.dart';
import '../integration/integration_helpers.dart';
import '../integration/live_integration_config.dart';

const int _messageCount = 5000;
const int _minPayloadBytes = 1024;
const int _maxPayloadBytes = 1024;
const int _flushInterval = 100;
const int _progressInterval = 5000;
const int _randomSeed = 42;

void main() {
  final LiveIntegrationConfig config = LiveIntegrationConfig.fromEnvironment();

  test(
    'live stress: 1 sender → 2 receivers × $_messageCount encrypted messages (1–5 KB)',
    () async {
      final Random random = Random(_randomSeed);
      final Directory tempDir = await Directory.systemTemp.createTemp('ssm_stress_1_');

      SecSendSession? txSession;
      SecSendSession? rx0Session;
      SecSendSession? rx1Session;
      StreamSubscription<Envelope>? rx0Sub;
      StreamSubscription<Envelope>? rx1Sub;

      try {
        txSession = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/tx.sqlite',
          log: config.verboseLogs ? (String m) => print('[tx] $m') : null,
        );
        assertSessionIdentity(txSession, label: 'sender');

        rx0Session = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/rx_0.sqlite',
          log: config.verboseLogs ? (String m) => print('[rx0] $m') : null,
        );
        assertSessionIdentity(rx0Session, label: 'receiver-0');

        rx1Session = await bootstrapSession(
          config: config,
          dbPath: '${tempDir.path}/rx_1.sqlite',
          log: config.verboseLogs ? (String m) => print('[rx1] $m') : null,
        );
        assertSessionIdentity(rx1Session, label: 'receiver-1');

        final _StressReceiverStats rx0Stats = _StressReceiverStats(_messageCount);
        final _StressReceiverStats rx1Stats = _StressReceiverStats(_messageCount);

        rx0Sub = rx0Session.messenger.on(EventChannel.message).listen((Envelope e) => _onStressEnvelope(e, rx0Stats, 'rx_0'));
        rx1Sub = rx1Session.messenger.on(EventChannel.message).listen((Envelope e) => _onStressEnvelope(e, rx1Stats, 'rx_1'));

        await startAndWaitConnected(rx0Session, config);
        await startAndWaitConnected(rx1Session, config);
        await startAndWaitConnected(txSession, config);

        final List<String> recipients = <String>[rx0Session.publicAddress, rx1Session.publicAddress];

        final List<SendTicket> ticketsRx0 = <SendTicket>[];
        final List<SendTicket> ticketsRx1 = <SendTicket>[];
        int totalBytesSent = 0;
        final Stopwatch sendWatch = Stopwatch()..start();

        for (int i = 0; i < _messageCount; i++) {
          final List<int> payloadBytes = _randomBytes(random);
          final String b64 = base64Encode(payloadBytes);
          final String hash = sha256.convert(payloadBytes).toString();
          totalBytesSent += payloadBytes.length;

          final Map<String, SendTicket> tickets = await txSession.messenger.send(
            type: ToolEventTypes.directMessage,
            payload: <String, dynamic>{
              'msg_index': i,
              'payload_data': b64,
              'payload_hash': hash,
              'payload_length': payloadBytes.length,
              'sent_at_ms': DateTime.now().millisecondsSinceEpoch,
            },
            recipients: recipients,
          );
          ticketsRx0.add(tickets[rx0Session.publicAddress]!);
          ticketsRx1.add(tickets[rx1Session.publicAddress]!);

          if (i > 0 && i % _flushInterval == 0) {
            await txSession.messenger.flush();
          }
          if ((i + 1) % _progressInterval == 0) {
            print('[stress][tx] sent ${i + 1} / $_messageCount');
          }
        }
        await txSession.messenger.flush();
        sendWatch.stop();

        print(
          '[stress][tx] send phase complete — $_messageCount messages, '
          '${totalBytesSent ~/ 1024} KB plaintext in ${sendWatch.elapsed.inSeconds}s',
        );

        await Future.wait(<Future<void>>[rx0Stats.done.future, rx1Stats.done.future]).timeout(
          const Duration(minutes: 30),
          onTimeout: () {
            fail(
              'Receivers timed out. '
              'rx_0=${rx0Stats.receivedIndices.length}/$_messageCount, '
              'rx_1=${rx1Stats.receivedIndices.length}/$_messageCount',
            );
          },
        );

        await waitForQueueDrain('${tempDir.path}/tx.sqlite', label: 'tx', timeout: const Duration(minutes: 5));

        int ackOk = 0;
        int ackFail = 0;
        for (final SendTicket t in <SendTicket>[...ticketsRx0, ...ticketsRx1]) {
          final EventStatus s = t.currentStatus;
          if (s == EventStatus.delivered || s == EventStatus.deliveredNoAck) {
            ackOk++;
          } else {
            ackFail++;
          }
        }

        expect(ticketsRx0.length + ticketsRx1.length, _messageCount * 2);
        expect(ackFail, 0, reason: 'all tickets delivered (ok=$ackOk)');
        expect(rx0Stats.receivedIndices.length, _messageCount);
        expect(rx0Stats.hashMismatches, 0);
        expect(rx1Stats.receivedIndices.length, _messageCount);
        expect(rx1Stats.hashMismatches, 0);

        await rx0Sub.cancel();
        await rx1Sub.cancel();
        rx0Sub = null;
        rx1Sub = null;

        try {
          await waitForQueueDrain('${tempDir.path}/tx.sqlite', label: 'tx-cleanup');
        } catch (_) {}

        await shutdownSession(txSession);
        txSession = null;
        await shutdownSession(rx0Session);
        rx0Session = null;
        await shutdownSession(rx1Session);
        rx1Session = null;

        expectQueueTablesEmpty('${tempDir.path}/tx.sqlite', label: 'tx');
        expectQueueTablesEmpty('${tempDir.path}/rx_0.sqlite', label: 'rx_0');
        expectQueueTablesEmpty('${tempDir.path}/rx_1.sqlite', label: 'rx_1');
      } finally {
        await rx0Sub?.cancel();
        await rx1Sub?.cancel();
        try {
          await waitForQueueDrain('${tempDir.path}/tx.sqlite', label: 'tx-finally');
        } catch (_) {}
        if (txSession != null) {
          await shutdownSession(txSession);
        }
        if (rx0Session != null) {
          await shutdownSession(rx0Session);
        }
        if (rx1Session != null) {
          await shutdownSession(rx1Session);
        }
        if (await tempDir.exists()) {
          await tempDir.delete(recursive: true);
        }
      }
    },
    skip: config.skipUnlessEnabled,
    timeout: const Timeout(Duration(minutes: 60)),
  );
}

class _StressReceiverStats {
  _StressReceiverStats(this.expectedCount);

  final int expectedCount;
  final Set<int> receivedIndices = <int>{};
  final Completer<void> done = Completer<void>();
  int totalMessages = 0;
  int totalBytes = 0;
  int hashMismatches = 0;

  void onEnvelope(Envelope envelope, String label) {
    if (envelope.type == EventType.commPipeAck) {
      return;
    }
    if (!isDirectMessageEnvelope(envelope)) {
      return;
    }

    totalMessages++;
    final Map<String, dynamic> payload = envelope.payload;
    final int msgIndex = payload['msg_index'] as int;
    final String payloadData = payload['payload_data'] as String;
    final String expectedHash = payload['payload_hash'] as String;
    final int payloadLength = payload['payload_length'] as int;

    receivedIndices.add(msgIndex);
    totalBytes += payloadLength;

    final String actualHash = sha256.convert(base64Decode(payloadData)).toString();
    if (actualHash != expectedHash) {
      hashMismatches++;
      print('[stress][$label] HASH MISMATCH at msg_index=$msgIndex');
    }

    if (totalMessages % _progressInterval == 0) {
      print('[stress][$label] $totalMessages / $expectedCount');
    }

    if (receivedIndices.length >= expectedCount && !done.isCompleted) {
      done.complete();
    }
  }
}

void _onStressEnvelope(Envelope e, _StressReceiverStats stats, String label) {
  stats.onEnvelope(e, label);
}

List<int> _randomBytes(Random random) {
  final int length = _minPayloadBytes + random.nextInt(_maxPayloadBytes - _minPayloadBytes + 1);
  return List<int>.generate(length, (_) => random.nextInt(256));
}
