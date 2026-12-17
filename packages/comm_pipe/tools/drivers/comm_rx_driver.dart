import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart' hide CommPipeConfig;

import '../pipe_factory.dart';
import 'driver_bootstrap.dart';
import 'driver_lifecycle_state.dart';

typedef CommRxEnvelopeFn = void Function(Envelope envelope);
typedef CommRxConnectionFn = void Function(CommPipeConnectionState state);
typedef CommRxLogFn = void Function(String message);

class CommRxDriver {
  final CommPipeConfig _config;
  final CommRxEnvelopeFn? _onEnvelope;
  final CommRxConnectionFn? _onConnectionState;
  final CommRxLogFn? _onLog;
  final PipeBootstrapFactory _bootstrapFactory;
  final MutableAuthToken? _authToken;

  final StreamController<DriverLifecycleState> _lifecycleStates = StreamController<DriverLifecycleState>.broadcast();
  final StreamController<Envelope> _envelopes = StreamController<Envelope>.broadcast();
  final StreamController<CommPipeConnectionState> _connectionStates = StreamController<CommPipeConnectionState>.broadcast();

  DriverLifecycleState _lifecycle = DriverLifecycleState.idle;
  PipeBootstrap? _bootstrap;
  CommPipe? _pipe;
  final List<StreamSubscription<Envelope>> _channelSubs = <StreamSubscription<Envelope>>[];
  StreamSubscription<CommPipeConnectionState>? _connectionStateSub;
  bool _disposed = false;

  CommRxDriver({
    required CommPipeConfig config,
    CommRxEnvelopeFn? onEnvelope,
    CommRxConnectionFn? onConnectionState,
    CommRxLogFn? onLog,
    PipeBootstrapFactory bootstrapFactory = bootstrapPipe,
    MutableAuthToken? authToken,
  }) : _config = config,
       _onEnvelope = onEnvelope,
       _onConnectionState = onConnectionState,
       _onLog = onLog,
       _bootstrapFactory = bootstrapFactory,
       _authToken = authToken;

  Stream<DriverLifecycleState> get lifecycleStates => _lifecycleStates.stream;
  Stream<Envelope> get envelopes => _envelopes.stream;
  Stream<CommPipeConnectionState> get connectionStates => _connectionStates.stream;

  DriverLifecycleState get lifecycle => _lifecycle;

  Future<void> start() async {
    _assertNotDisposed();
    if (_lifecycle == DriverLifecycleState.running) return;
    if (_lifecycle == DriverLifecycleState.starting || _lifecycle == DriverLifecycleState.stopping) {
      throw StateError('CommRxDriver is busy with transition: $_lifecycle');
    }

    _setLifecycle(DriverLifecycleState.starting);
    try {
      _bootstrap ??= await _bootstrapFactory(_config, authToken: _authToken);
      _pipe ??= _bootstrap!.pipe;

      await _clearSubscriptions();
      _connectionStateSub = _pipe!.onConnectionState().listen((state) {
        _connectionStates.add(state);
        _onConnectionState?.call(state);
      });
      _channelSubs.add(_pipe!.on(EventChannel.message).listen(_emitEnvelope));
      _channelSubs.add(_pipe!.on(EventChannel.call).listen(_emitEnvelope));
      _channelSubs.add(_pipe!.on(EventChannel.presence).listen(_emitEnvelope));
      _channelSubs.add(_pipe!.on(EventChannel.system).listen(_emitEnvelope));

      await _pipe!.start();
      _onLog?.call('[CommRxDriver] started');
      _setLifecycle(DriverLifecycleState.running);
    } catch (_) {
      _setLifecycle(DriverLifecycleState.failed);
      rethrow;
    }
  }

  Future<void> waitForConnection({Duration? timeout}) async {
    _assertNotDisposed();
    if (_lifecycle != DriverLifecycleState.running) {
      throw StateError('CommRxDriver must be running before waitForConnection');
    }
    final budget = timeout ?? Duration(seconds: _config.pusherConfig.waitTimeoutSeconds);
    final waitForSubscription = _bootstrap!.waitForSubscription;
    if (waitForSubscription != null) {
      await waitForSubscription(budget);
    } else {
      await _pipe!.waitForConnection(timeout: budget);
    }
  }

  Future<void> shutdown() async {
    if (_disposed) return;
    if (_lifecycle == DriverLifecycleState.stopping ||
        _lifecycle == DriverLifecycleState.stopped ||
        _lifecycle == DriverLifecycleState.idle) {
      _setLifecycle(DriverLifecycleState.stopped);
      return;
    }

    _setLifecycle(DriverLifecycleState.stopping);
    try {
      await _logStoreState(phase: 'before_shutdown');
      await _clearSubscriptions();
      await _pipe?.shutdown();
      _onLog?.call('[CommRxDriver] shutdown complete');
      _setLifecycle(DriverLifecycleState.stopped);
    } catch (_) {
      _setLifecycle(DriverLifecycleState.failed);
      rethrow;
    }
  }

  void dispose() {
    if (_disposed) return;
    _disposed = true;

    unawaited(_clearSubscriptions());
    _pipe?.dispose();
    _pipe = null;
    final onDispose = _bootstrap?.onDispose;
    if (onDispose != null) unawaited(onDispose());
    _bootstrap = null;
    if (!_lifecycleStates.isClosed) {
      _lifecycleStates.close();
    }
    if (!_envelopes.isClosed) {
      _envelopes.close();
    }
    if (!_connectionStates.isClosed) {
      _connectionStates.close();
    }
  }

  Future<void> _clearSubscriptions() async {
    for (final sub in _channelSubs) {
      await sub.cancel();
    }
    _channelSubs.clear();
    await _connectionStateSub?.cancel();
    _connectionStateSub = null;
  }

  void _emitEnvelope(Envelope envelope) {
    _envelopes.add(envelope);
    _onEnvelope?.call(envelope);
  }

  void _setLifecycle(DriverLifecycleState lifecycle) {
    if (_lifecycle == lifecycle) return;
    _lifecycle = lifecycle;
    if (!_lifecycleStates.isClosed) {
      _lifecycleStates.add(lifecycle);
    }
  }

  void _assertNotDisposed() {
    if (_disposed) {
      throw StateError('CommRxDriver is already disposed');
    }
  }

  Future<void> _logStoreState({required String phase}) async {
    final store = _bootstrap?.store;
    if (store == null) return;
    try {
      final EventStoreSqliteInfo info = await store.logStoreInfo();
      _onLog?.call(
        '[CommRxDriver][db_state][$phase] '
        'total=${info.totalRecords} '
        'outbound=${info.outboundRecords} '
        'inbound=${info.inboundRecords} '
        'processed=${info.processedRecords}',
      );
    } catch (error) {
      _onLog?.call('[CommRxDriver][db_state][$phase] failed to collect: $error');
    }
  }
}
