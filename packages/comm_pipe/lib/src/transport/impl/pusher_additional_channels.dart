import 'dart:async';

import 'package:comm_pipe/src/transport/impl/inbound_transport.dart';
import 'package:comm_pipe/src/transport/impl/pusher_channel_set.dart';
import 'package:comm_pipe/src/transport/impl/pusher_client_adapter.dart';

/// Optional capability; existing single-channel adapters retain their API.
abstract interface class PusherAdditionalChannelAdapter {
  PusherChannelBinding bindAdditionalChannel(String name, {required void Function(Object? error) onAuthFailed});
}

/// Owns auxiliary listeners and deadlines, never the socket or primary channel.
final class PusherAdditionalChannels {
  PusherAdditionalChannels({
    required this.channelSet,
    required this.client,
    required this.onFrame,
    required this.ackTimeout,
    this.onFailure,
    this.onSubscribed,
  });

  final PusherChannelSet channelSet;
  final PusherClientAdapter client;
  final void Function(InboundFrame frame) onFrame;
  final Duration ackTimeout;
  final void Function(Object? error)? onFailure;
  final void Function(String channel)? onSubscribed;

  final Map<String, _AdditionalBinding> _bindings = <String, _AdditionalBinding>{};
  StreamSubscription<Set<String>>? _changes;
  bool _connected = false;
  int _generation = 0;

  void connected() {
    final List<_AdditionalBinding> existing = _bindings.values.toList();
    _connected = true;
    _changes ??= channelSet.changes.listen(_apply);
    _apply(channelSet.channels);
    for (final _AdditionalBinding binding in existing) {
      if (binding.active) _subscribe(binding);
    }
  }

  void _apply(Set<String> wanted) {
    if (!_connected) return;
    for (final String name in _bindings.keys.toList()) {
      if (!wanted.contains(name) || _bindings[name]!.rejected) {
        final _AdditionalBinding old = _bindings.remove(name)!;
        old.active = false;
        unawaited(old.close());
      }
    }
    final PusherClientAdapter adapter = client;
    if (adapter is! PusherAdditionalChannelAdapter) {
      if (wanted.isNotEmpty) onFailure?.call(UnsupportedError('Additional private subscriptions are unavailable'));
      return;
    }
    final PusherAdditionalChannelAdapter multiChannel = adapter as PusherAdditionalChannelAdapter;
    final int generation = _generation;
    for (final String name in wanted) {
      if (_bindings.containsKey(name)) continue;
      late final _AdditionalBinding state;
      late final PusherChannelBinding binding;
      try {
        binding = multiChannel.bindAdditionalChannel(
          name,
          onAuthFailed: (Object? error) {
            if (generation != _generation) return;
            if (!state.active || !identical(_bindings[name], state)) return;
            state.confirmed = false;
            state.rejected = true;
            state.deadline?.cancel();
            onFailure?.call(error);
          },
        );
      } catch (error) {
        onFailure?.call(error);
        continue;
      }
      state = _AdditionalBinding(binding);
      _bindings[name] = state;
      state.subscriptions.add(
        binding.frames.listen((InboundFrame frame) {
          if (state.active &&
              state.confirmed &&
              identical(_bindings[name], state) &&
              generation == _generation &&
              channelSet.channels.contains(name)) {
            onFrame(InboundFrame(name: frame.name, data: frame.data, channelName: name, memoryOnly: true));
          }
        }),
      );
      state.subscriptions.add(
        binding.subscriptionSucceeded.listen((String channel) {
          if (!state.active ||
              state.rejected ||
              state.confirmed ||
              !identical(_bindings[name], state) ||
              generation != _generation ||
              channel != name)
            return;
          state.confirmed = true;
          state.deadline?.cancel();
          onSubscribed?.call(name);
        }),
      );
      state.subscriptions.add(
        binding.subscriptionErrors.listen((String _) {
          if (!state.active || !identical(_bindings[name], state) || generation != _generation) return;
          state.confirmed = false;
          state.rejected = true;
          state.deadline?.cancel();
          onFailure?.call(StateError('Additional subscription rejected'));
        }),
      );
      _subscribe(state);
    }
  }

  void _subscribe(_AdditionalBinding binding) {
    binding.confirmed = false;
    binding.rejected = false;
    binding.deadline?.cancel();
    binding.binding.subscribe();
    if (ackTimeout > Duration.zero) {
      binding.deadline = Timer(ackTimeout, () {
        if (binding.active && !binding.confirmed) {
          binding.rejected = true;
          binding.binding.unsubscribe();
          onFailure?.call(TimeoutException('Additional subscription was not acknowledged', ackTimeout));
        }
      });
    }
  }

  Future<void> disconnected() async {
    _connected = false;
    _generation++;
    final StreamSubscription<Set<String>>? changes = _changes;
    _changes = null;
    final List<_AdditionalBinding> retired = _bindings.values.toList();
    _bindings.clear();
    for (final _AdditionalBinding binding in retired) {
      binding.active = false;
    }
    // Unsubscribe synchronously before yielding: a new socket may rebind the
    // same cached channel while cancellation of old listeners is awaiting.
    final List<Future<void>> teardown = <Future<void>>[for (final _AdditionalBinding binding in retired) binding.close()];
    await changes?.cancel();
    await Future.wait(teardown);
  }
}

final class _AdditionalBinding {
  _AdditionalBinding(this.binding);
  final PusherChannelBinding binding;
  final List<StreamSubscription<dynamic>> subscriptions = <StreamSubscription<dynamic>>[];
  Timer? deadline;
  bool active = true;
  bool confirmed = false;
  bool rejected = false;

  Future<void> close() async {
    active = false;
    deadline?.cancel();
    binding.unsubscribe();
    for (final StreamSubscription<dynamic> subscription in subscriptions) {
      await subscription.cancel();
    }
    subscriptions.clear();
  }
}
