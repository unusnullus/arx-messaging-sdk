import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';

/// Minimal in-memory [InboundTransport] that exposes a controllable event
/// stream. `connect`/`disconnect` are no-ops so the fake never blocks
/// `CommPipe.start`.
class FakeInboundTransport implements InboundTransport {
  final StreamController<RawInboundEvent> _controller = StreamController<RawInboundEvent>.broadcast();

  @override
  Stream<RawInboundEvent> get events => _controller.stream;

  @override
  Stream<void> get liveness => const Stream<void>.empty();

  @override
  Future<void> connect() async {}

  @override
  Future<void> disconnect() async {
    if (!_controller.isClosed) {
      await _controller.close();
    }
  }

  @override
  Future<void> waitForConnection({Duration timeout = const Duration(seconds: 10)}) async {}

  @override
  Future<void> confirmAccepted(RawInboundEvent event) async {}

  @override
  bool get isConnected => false;

  @override
  Future<void> reconnect() async {
    await disconnect();
    await connect();
  }

  /// PRD-253 — no separate client to discard in a fake; a reconnect is equivalent.
  @override
  Future<void> rebuild({bool keepBackoff = false}) => reconnect();

  @override
  Stream<InboundTransportConnectionState> get connectionEvents => const Stream<InboundTransportConnectionState>.empty();
}

/// Minimal [OutboundTransport] that always returns a successful empty
/// batch. Tests that need to assert on outbound payloads should subclass
/// or wrap this fake.
class FakeOutboundTransport implements OutboundTransport {
  @override
  Future<BatchResult> sendBatch(List<OutboundEnvelope> events) async {
    return const BatchResult(serverTimestamp: 0, recipientResults: <RecipientResult>[], success: true);
  }
}

/// Minimal [EventStore] for tests that do not exercise persistence. All
/// queries return empty results and writes are no-ops.
class FakeEventStore implements EventStore {
  @override
  dynamic noSuchMethod(Invocation invocation) => null;

  @override
  Future<void> enqueue(OutboundEntry entry) async {}

  @override
  Future<List<OutboundEntry>> dequeueReady({
    int limit = 100,
    Duration cooldown = const Duration(seconds: 60),
    int? maxAttempts,
    Set<String> excluding = const <String>{},
  }) async {
    return <OutboundEntry>[];
  }

  @override
  Future<int> incrementSendAttempts(String eventId) async => 0;

  @override
  Future<bool> hasPendingOutbound({Set<String> excluding = const <String>{}}) async => false;

  @override
  Future<int> deleteSubmittedBefore(int cutoffMs, {int limit = 500}) async => 0;

  @override
  Future<List<InboundEntry>> getPendingInbound({int limit = 100, int? nowMs}) async => <InboundEntry>[];

  @override
  Future<int> allocateSeqno(String recipientAddr) async => 1;

  @override
  Future<int> evictProcessedBefore(int cutoffTimestamp) async => 0;

  @override
  Future<void> clear() async {}

  @override
  Future<void> checkpoint({bool truncate = false}) async {}

  @override
  Future<void> configureAutoReclaim({required bool enabled}) async {}
}
