// ignore_for_file: avoid_print

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:comm_pipe/comm_pipe.dart' hide CommPipeConfig;
import 'package:crypto/crypto.dart';
import 'package:test/test.dart';

import '../../drivers/comm_rx_driver.dart';
import '../../drivers/comm_tx_driver.dart';
import '../../utils/tool_event_types.dart';
import '../config/live_integration_config.dart';

const int _messageCount = 5000;
const int _minPayloadBytes = 1024;
const int _maxPayloadBytes = 3048;
const int _flushInterval = 100;
const int _progressInterval = 5000;
const int _randomSeed = 42;

void main() {
  final config = LiveIntegrationConfig.fromEnvironment();
  final String? skipReason = config.enabled ? null : 'Set COMM_PIPE_RUN_LIVE_INTEGRATION=1 to enable stress test.';

  test(
    'stress: 1 sender → 2 receivers × $_messageCount messages (1–5 KB payloads)',
    () async {
      final random = Random(_randomSeed);
      final Directory tempDir = await Directory.systemTemp.createTemp('comm_pipe_stress_1_');

      CommTxDriver? txDriver;
      CommRxDriver? rx0Driver;
      CommRxDriver? rx1Driver;
      StreamSubscription<Envelope>? rx0Sub;
      StreamSubscription<Envelope>? rx1Sub;
      String? txDbPath;
      String? rx0DbPath;
      String? rx1DbPath;

      final String runId = newTestRunId();

      try {
        // ── Register 3 identities ──────────────────────────────────────

        final sender = await config.enrollIdentity(0, label: 'sender');

        final receiver0 = await config.enrollIdentity(1, label: 'receiver-0');

        final receiver1 = await config.enrollIdentity(2, label: 'receiver-1');

        txDbPath = '${tempDir.path}/tx.sqlite';
        rx0DbPath = '${tempDir.path}/rx_0.sqlite';
        rx1DbPath = '${tempDir.path}/rx_1.sqlite';

        final txPipeConfig = buildPipeConfig(
          logTag: 'stress_tx',
          dbPath: txDbPath,
          walletpub: sender.publicAddress,
          authBearerToken: sender.accessToken,
          installationToken: sender.installationToken,
          config: config,
          maxLogLevel: LogLevel.warn,
        );
        final rx0PipeConfig = buildPipeConfig(
          logTag: 'stress_rx_0',
          dbPath: rx0DbPath,
          walletpub: receiver0.publicAddress,
          authBearerToken: receiver0.accessToken,
          installationToken: receiver0.installationToken,
          config: config,
          maxLogLevel: LogLevel.warn,
        );
        final rx1PipeConfig = buildPipeConfig(
          logTag: 'stress_rx_1',
          dbPath: rx1DbPath,
          walletpub: receiver1.publicAddress,
          authBearerToken: receiver1.accessToken,
          installationToken: receiver1.installationToken,
          config: config,
          maxLogLevel: LogLevel.warn,
        );

        // ── Receivers ──────────────────────────────────────────────────
        final rx0Stats = _ReceiverStats(_messageCount);
        final rx1Stats = _ReceiverStats(_messageCount);

        rx0Driver = CommRxDriver(config: rx0PipeConfig, onLog: config.verboseLogs ? (m) => print('[rx0] $m') : null);
        rx1Driver = CommRxDriver(config: rx1PipeConfig, onLog: config.verboseLogs ? (m) => print('[rx1] $m') : null);

        rx0Sub = rx0Driver.envelopes.listen((e) {
          if (isFromRun(e, runId)) _onReceiverEnvelope(e, rx0Stats, 'rx_0');
        });
        rx1Sub = rx1Driver.envelopes.listen((e) {
          if (isFromRun(e, runId)) _onReceiverEnvelope(e, rx1Stats, 'rx_1');
        });

        await rx0Driver.start();
        await rx1Driver.start();
        await Future.wait([
          rx0Driver.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds)),
          rx1Driver.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds)),
        ]);

        // ── Sender ─────────────────────────────────────────────────────
        txDriver = CommTxDriver(config: txPipeConfig, onLog: config.verboseLogs ? (m) => print('[tx] $m') : null);
        await txDriver.start();
        final pipe = txDriver.pipe!;
        await txDriver.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));

        final recipients = [config.destinationFor(receiver0), config.destinationFor(receiver1)];

        // ── Send loop ──────────────────────────────────────────────────
        final ticketsRx0 = <SendTicket>[];
        final ticketsRx1 = <SendTicket>[];
        int totalBytesSent = 0;

        final sendWatch = Stopwatch()..start();

        for (var i = 0; i < _messageCount; i++) {
          final payloadBytes = _randomBytes(random);
          final b64 = base64Encode(payloadBytes);
          final hash = sha256.convert(payloadBytes).toString();
          totalBytesSent += payloadBytes.length;

          final tickets = await pipe.send(
            type: ToolEventTypes.directMessage,
            payload: <String, dynamic>{
              'run_id': runId,
              'msg_index': i,
              'payload_data': b64,
              'payload_hash': hash,
              'payload_length': payloadBytes.length,
              'sent_at_ms': DateTime.now().millisecondsSinceEpoch,
            },
            recipients: recipients,
          );

          ticketsRx0.add(tickets[config.destinationFor(receiver0)]!);
          ticketsRx1.add(tickets[config.destinationFor(receiver1)]!);

          if (i > 0 && i % _flushInterval == 0) {
            await pipe.flush();
          }
          if ((i + 1) % _progressInterval == 0) {
            print('[stress][tx] sent ${i + 1} / $_messageCount');
          }
        }
        await pipe.flush();
        sendWatch.stop();
        final sendDuration = sendWatch.elapsed;

        print(
          '[stress][tx] send phase complete — '
          '$_messageCount messages in ${sendDuration.inSeconds}s',
        );

        // ── Wait for receivers to collect all envelopes ────────────────
        await Future.wait(<Future<void>>[
          waitWithProgress(
            done: rx0Stats.done.future,
            progress: () => rx0Stats.receivedIndices.length,
            noProgressTimeout: const Duration(seconds: 120),
            absoluteTimeout: const Duration(minutes: 30),
            label: 'rx_0',
          ),
          waitWithProgress(
            done: rx1Stats.done.future,
            progress: () => rx1Stats.receivedIndices.length,
            noProgressTimeout: const Duration(seconds: 120),
            absoluteTimeout: const Duration(minutes: 30),
            label: 'rx_1',
          ),
        ]);

        // ── Wait for TX queue drain (ensures all ACKs processed) ───────
        await waitForQueueDrain(txDbPath, label: 'tx', timeout: const Duration(minutes: 5));

        // ── Verify sender ACKs ─────────────────────────────────────────
        int ackOk = 0;
        int ackFail = 0;
        for (final t in [...ticketsRx0, ...ticketsRx1]) {
          final s = t.currentStatus;
          if (s == EventStatus.delivered || s == EventStatus.deliveredNoAck) {
            ackOk++;
          } else {
            ackFail++;
          }
        }

        // ── Assertions ─────────────────────────────────────────────────
        expect(ticketsRx0.length + ticketsRx1.length, _messageCount * 2, reason: 'expected ${_messageCount * 2} total tickets');
        expect(ackFail, 0, reason: 'all tickets should be delivered (ok=$ackOk, fail=$ackFail)');

        expect(rx0Stats.receivedIndices.length, _messageCount, reason: 'rx_0 should have $_messageCount unique messages');
        expect(rx0Stats.hashMismatches, 0, reason: 'rx_0 hash mismatches');

        expect(rx1Stats.receivedIndices.length, _messageCount, reason: 'rx_1 should have $_messageCount unique messages');
        expect(rx1Stats.hashMismatches, 0, reason: 'rx_1 hash mismatches');

        // ── Report ─────────────────────────────────────────────────────
        _printReport(
          sendDuration: sendDuration,
          totalBytesSent: totalBytesSent,
          ackOk: ackOk,
          ackFail: ackFail,
          rxEntries: [('rx_0', rx0Stats), ('rx_1', rx1Stats)],
        );
      } finally {
        await rx0Sub?.cancel();
        await rx1Sub?.cancel();

        await drainAll(
          <({String path, String label})>[
            if (txDbPath != null) (path: txDbPath, label: 'tx-cleanup'),
            if (rx0DbPath != null) (path: rx0DbPath, label: 'rx_0-cleanup'),
            if (rx1DbPath != null) (path: rx1DbPath, label: 'rx_1-cleanup'),
          ],
          timeout: const Duration(minutes: 5),
          absoluteTimeout: const Duration(minutes: 10),
          bestEffort: true,
        );

        if (txDriver != null) {
          await txDriver.shutdown();
          txDriver.dispose();
        }
        if (rx0Driver != null) {
          await rx0Driver.shutdown();
          rx0Driver.dispose();
        }
        if (rx1Driver != null) {
          await rx1Driver.shutdown();
          rx1Driver.dispose();
        }
        if (txDbPath != null) {
          expectQueueTablesEmpty(txDbPath, label: 'tx', requireInboundEmpty: false);
        }
        if (rx0DbPath != null) {
          expectQueueTablesEmpty(rx0DbPath, label: 'rx_0', requireInboundEmpty: false);
        }
        if (rx1DbPath != null) {
          expectQueueTablesEmpty(rx1DbPath, label: 'rx_1', requireInboundEmpty: false);
        }
        if (await tempDir.exists()) {
          await tempDir.delete(recursive: true);
        }
      }
    },
    skip: skipReason,
    timeout: const Timeout(Duration(minutes: 60)),
  );
}

// ─── Receiver stats & processing ───────────────────────────────────────────

class _ReceiverStats {
  final int expectedCount;
  final Set<int> receivedIndices = {};
  final Completer<void> done = Completer<void>();
  int totalMessages = 0;
  int totalBytes = 0;
  int hashMismatches = 0;
  DateTime? firstMessageTime;
  DateTime? lastMessageTime;

  _ReceiverStats(this.expectedCount);
}

void _onReceiverEnvelope(Envelope envelope, _ReceiverStats stats, String label) {
  if (envelope.type != ToolEventTypes.directMessage) return;

  final now = DateTime.now();
  stats.firstMessageTime ??= now;
  stats.lastMessageTime = now;
  stats.totalMessages++;

  final payload = envelope.payload;
  final msgIndex = payload['msg_index'] as int;
  final payloadData = payload['payload_data'] as String;
  final expectedHash = payload['payload_hash'] as String;
  final payloadLength = payload['payload_length'] as int;

  stats.receivedIndices.add(msgIndex);
  stats.totalBytes += payloadLength;

  final actualHash = sha256.convert(base64Decode(payloadData)).toString();
  if (actualHash != expectedHash) {
    stats.hashMismatches++;
    print('[stress][$label] HASH MISMATCH at msg_index=$msgIndex');
  }

  if (stats.totalMessages % _progressInterval == 0) {
    print('[stress][$label] ${stats.totalMessages} / ${stats.expectedCount}');
  }

  if (stats.receivedIndices.length >= stats.expectedCount && !stats.done.isCompleted) {
    stats.done.complete();
  }
}

// ─── Payload generation ────────────────────────────────────────────────────

List<int> _randomBytes(Random random) {
  final length = _minPayloadBytes + random.nextInt(_maxPayloadBytes - _minPayloadBytes + 1);
  return List<int>.generate(length, (_) => random.nextInt(256));
}

// ─── Report ────────────────────────────────────────────────────────────────

void _printReport({
  required Duration sendDuration,
  required int totalBytesSent,
  required int ackOk,
  required int ackFail,
  required List<(String, _ReceiverStats)> rxEntries,
}) {
  final sendSec = sendDuration.inMilliseconds / 1000.0;
  final txMsgSec = sendSec > 0 ? _messageCount / sendSec : 0.0;
  final txBytesSec = sendSec > 0 ? totalBytesSent / sendSec : 0.0;
  final totalAcks = ackOk + ackFail;
  final ackPct = totalAcks > 0 ? (ackOk / totalAcks) * 100.0 : 0.0;

  const divider = '════════════════════════════════════════════════════════════';
  const thin = '────────────────────────────────────────────────────────────';

  final buf = StringBuffer()
    ..writeln()
    ..writeln(divider)
    ..writeln('  STRESS TEST RESULTS')
    ..writeln(divider)
    ..writeln('  Messages:          $_messageCount')
    ..writeln('  Receivers:         ${rxEntries.length}')
    ..writeln('  Payload range:     $_minPayloadBytes – $_maxPayloadBytes bytes')
    ..writeln('  Send duration:     ${sendSec.toStringAsFixed(1)} s')
    ..writeln(thin)
    ..writeln('  SENDER')
    ..writeln('    Messages sent:     $_messageCount')
    ..writeln('    Total data out:    ${_fmtBytes(totalBytesSent)}')
    ..writeln('    Throughput:        ${txMsgSec.toStringAsFixed(1)} msg/s')
    ..writeln('    Bandwidth:         ${_fmtBytes(txBytesSec.round())}/s')
    ..writeln(
      '    ACK success:       $ackOk / $totalAcks '
      '(${ackPct.toStringAsFixed(1)}%)',
    );

  for (final (label, stats) in rxEntries) {
    final rxDur = (stats.firstMessageTime != null && stats.lastMessageTime != null)
        ? stats.lastMessageTime!.difference(stats.firstMessageTime!)
        : Duration.zero;
    final rxSec = rxDur.inMilliseconds / 1000.0;
    final rxMsgSec = rxSec > 0 ? stats.receivedIndices.length / rxSec : 0.0;
    final rxBytesSec = rxSec > 0 ? stats.totalBytes / rxSec : 0.0;
    final dupes = stats.totalMessages - stats.receivedIndices.length;

    buf
      ..writeln(thin)
      ..writeln('  RECEIVER $label')
      ..writeln('    Messages received: ${stats.receivedIndices.length}')
      ..writeln('    Total data in:     ${_fmtBytes(stats.totalBytes)}')
      ..writeln('    Throughput:        ${rxMsgSec.toStringAsFixed(1)} msg/s')
      ..writeln('    Bandwidth:         ${_fmtBytes(rxBytesSec.round())}/s')
      ..writeln('    Duration:          ${rxSec.toStringAsFixed(1)} s')
      ..writeln('    Hash mismatches:   ${stats.hashMismatches}')
      ..writeln('    Duplicates:        $dupes');
  }

  buf.writeln(divider);
  print(buf);
}

String _fmtBytes(int bytes) {
  if (bytes < 1024) return '$bytes B';
  if (bytes < 1024 * 1024) return '${(bytes / 1024).toStringAsFixed(1)} KB';
  if (bytes < 1024 * 1024 * 1024) {
    return '${(bytes / (1024 * 1024)).toStringAsFixed(1)} MB';
  }
  return '${(bytes / (1024 * 1024 * 1024)).toStringAsFixed(2)} GB';
}
