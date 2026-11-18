import 'dart:async';

import 'package:comm_pipe/comm_pipe_core.dart';
import 'package:comm_pipe/src/transport/impl/pusher_additional_channels.dart';
import 'package:dart_pusher_channels/dart_pusher_channels.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

void main() {
  test('auxiliary subscriptions confirm separately, remove immediately and reuse the socket', () async {
    final PusherChannelSet channels = PusherChannelSet()..replace(<String>['private-extra.1']);
    final _Client client = _Client();
    final List<InboundFrame> frames = <InboundFrame>[];
    final List<String> confirmed = <String>[];
    final PusherAdditionalChannels manager = PusherAdditionalChannels(
      channelSet: channels,
      client: client,
      onFrame: frames.add,
      onSubscribed: confirmed.add,
      ackTimeout: Duration.zero,
    );
    manager.connected();
    final _Channel first = client.channels['private-extra.1']!;
    first.frames.add(const InboundFrame(name: 'direct_message', data: 'ephemeral'));
    expect(frames, isEmpty);
    first.acks.add('private-extra.1');
    expect(confirmed, <String>['private-extra.1']);
    first.frames.add(const InboundFrame(name: 'direct_message', data: 'ephemeral'));
    expect(frames.single.memoryOnly, isTrue);
    expect(frames.single.channelName, 'private-extra.1');
    channels.replace(<String>['private-extra.2']);
    first.frames.add(const InboundFrame(name: 'direct_message', data: 'late'));
    expect(frames, hasLength(1));
    expect(first.unsubscriptions, 1);
    expect(client.connects, 0);
    expect(client.primaryBindings, 0);
    await manager.disconnected();
    expect(client.channels['private-extra.2']!.unsubscriptions, 1);
    await channels.close();
    await client.close();
  });

  test('authorization rejection cannot stop or reconnect the primary socket', () async {
    final PusherChannelSet channels = PusherChannelSet()..replace(<String>['private-extra.1']);
    final _Client client = _Client();
    final List<Object?> failures = <Object?>[];
    final List<InboundFrame> frames = <InboundFrame>[];
    final PusherAdditionalChannels manager = PusherAdditionalChannels(
      channelSet: channels,
      client: client,
      onFrame: frames.add,
      ackTimeout: Duration.zero,
      onFailure: failures.add,
    );
    manager.connected();
    final _Channel channel = client.channels['private-extra.1']!;
    channel.failAuth(const PusherChannelAuthRejected(403));
    channel.acks.add('private-extra.1');
    channel.frames.add(const InboundFrame(name: 'private_response', data: 'secret'));
    expect(frames, isEmpty);
    expect(failures, hasLength(1));
    expect(client.connects, 0);
    await manager.disconnected();
    manager.connected();
    expect(channel.subscriptions, 2);
    channel.acks.add('private-extra.1');
    channel.frames.add(const InboundFrame(name: 'private_response', data: 'fresh'));
    expect(frames, hasLength(1));
    await manager.disconnected();
    await channels.close();
    await client.close();
  });

  test('reconciliation rebinds a rejected subscription without reconnecting the primary socket', () async {
    final PusherChannelSet channels = PusherChannelSet()..replace(<String>['private-extra.1']);
    final _Client client = _Client();
    final List<InboundFrame> frames = <InboundFrame>[];
    final List<String> confirmed = <String>[];
    final PusherAdditionalChannels manager = PusherAdditionalChannels(
      channelSet: channels,
      client: client,
      onFrame: frames.add,
      onSubscribed: confirmed.add,
      ackTimeout: Duration.zero,
    );
    try {
      manager.connected();
      final _Channel channel = client.channels['private-extra.1']!;
      final void Function(Object?) retiredAuth = channel.failAuth;
      retiredAuth(const PusherChannelAuthRejected(403));
      channel.acks.add('private-extra.1');
      expect(confirmed, isEmpty);

      channels.replace(<String>['private-extra.1', 'private-extra.2']);
      expect(client.bindings['private-extra.1'], 2);
      expect(channel.subscriptions, 2);
      expect(channel.unsubscriptions, 1);
      retiredAuth(const PusherChannelAuthRejected(403));
      channel.acks.add('private-extra.1');
      channel.frames.add(const InboundFrame(name: 'nexo_account_changed', data: 'fresh'));
      expect(confirmed, <String>['private-extra.1']);
      expect(frames.single.data, 'fresh');
      expect(client.connects, 0);
      expect(client.primaryBindings, 0);
    } finally {
      await manager.disconnected();
      await channels.close();
      await client.close();
    }
  });

  test('a confirmed auxiliary binding announces each subscription only once', () async {
    final PusherChannelSet channels = PusherChannelSet()..replace(<String>['private-extra.1']);
    final _Client client = _Client();
    final List<String> confirmed = <String>[];
    final PusherAdditionalChannels manager = PusherAdditionalChannels(
      channelSet: channels,
      client: client,
      onFrame: (_) {},
      onSubscribed: confirmed.add,
      ackTimeout: Duration.zero,
    );
    try {
      manager.connected();
      final _Channel channel = client.channels['private-extra.1']!;
      channel.acks.add('private-extra.1');
      channel.acks.add('private-extra.1');
      channels.replace(<String>['private-extra.1', 'private-extra.2']);
      expect(client.bindings['private-extra.1'], 1);
      expect(confirmed, <String>['private-extra.1']);
    } finally {
      await manager.disconnected();
      await channels.close();
      await client.close();
    }
  });

  test('reconciliation rebinds timed-out channels and fences their old authorization callback', () async {
    final PusherChannelSet channels = PusherChannelSet()..replace(<String>['private-extra.1']);
    final _Client client = _Client();
    final List<InboundFrame> frames = <InboundFrame>[];
    final List<Object?> failures = <Object?>[];
    final PusherAdditionalChannels manager = PusherAdditionalChannels(
      channelSet: channels,
      client: client,
      onFrame: frames.add,
      ackTimeout: const Duration(seconds: 5),
      onFailure: failures.add,
    );
    try {
      fakeAsync((FakeAsync async) {
        manager.connected();
        final _Channel channel = client.channels['private-extra.1']!;
        final void Function(Object?) retiredAuth = channel.failAuth;
        async.elapse(const Duration(seconds: 5));
        channel.acks.add('private-extra.1');
        channel.frames.add(const InboundFrame(name: 'nexo_account_changed', data: 'late'));
        expect(frames, isEmpty);
        channels.replace(<String>['private-extra.1', 'private-extra.2']);
        expect(client.bindings['private-extra.1'], 2);
        retiredAuth(const PusherChannelAuthRejected(403));
        channel.acks.add('private-extra.1');
        channel.frames.add(const InboundFrame(name: 'nexo_account_changed', data: 'fresh'));
        expect(frames.single.data, 'fresh');
        expect(failures.single, isA<TimeoutException>());
        expect(client.connects, 0);
        expect(client.primaryBindings, 0);
        async.flushMicrotasks();
      });
    } finally {
      await manager.disconnected();
      await channels.close();
      await client.close();
    }
  });

  test('refresh recovers the same rejected channel without duplicating pending or confirmed subscriptions', () async {
    final PusherChannelSet channels = PusherChannelSet()..replace(<String>['private-extra.1']);
    final _Client client = _Client();
    final List<InboundFrame> frames = <InboundFrame>[];
    final List<String> confirmed = <String>[];
    final List<Object?> failures = <Object?>[];
    final PusherAdditionalChannels manager = PusherAdditionalChannels(
      channelSet: channels,
      client: client,
      onFrame: frames.add,
      onSubscribed: confirmed.add,
      onFailure: failures.add,
      ackTimeout: Duration.zero,
    );
    try {
      manager.connected();
      final _Channel channel = client.channels['private-extra.1']!;
      final void Function(Object?) retiredAuth = channel.failAuth;
      channels.refresh();
      channels.refresh();
      expect(client.bindings['private-extra.1'], 1);
      expect(channel.subscriptions, 1);
      retiredAuth(const PusherChannelAuthRejected(403));
      channels.refresh();
      channels.refresh();
      expect(client.bindings['private-extra.1'], 2);
      expect(channel.subscriptions, 2);
      retiredAuth(const PusherChannelAuthRejected(403));
      channel.acks.add('private-extra.1');
      channels.refresh();
      channel.acks.add('private-extra.1');
      channel.frames.add(const InboundFrame(name: 'nexo_account_changed', data: 'fresh'));
      expect(client.bindings['private-extra.1'], 2);
      expect(confirmed, <String>['private-extra.1']);
      expect(frames.single.data, 'fresh');
      expect(failures, hasLength(1));
      channels.replace(const <String>[]);
      retiredAuth(const PusherChannelAuthRejected(403));
      channel.frames.add(const InboundFrame(name: 'nexo_account_changed', data: 'retired'));
      expect(frames, hasLength(1));
      expect(failures, hasLength(1));
      expect(client.connects, 0);
      expect(client.primaryBindings, 0);
    } finally {
      await manager.disconnected();
      await channels.close();
      await client.close();
    }
  });

  test('refresh recovers a timed-out channel on the existing socket', () async {
    final PusherChannelSet channels = PusherChannelSet()..replace(<String>['private-extra.1']);
    final _Client client = _Client();
    final List<InboundFrame> frames = <InboundFrame>[];
    final PusherAdditionalChannels manager = PusherAdditionalChannels(
      channelSet: channels,
      client: client,
      onFrame: frames.add,
      ackTimeout: const Duration(seconds: 5),
    );
    try {
      fakeAsync((FakeAsync async) {
        manager.connected();
        final _Channel channel = client.channels['private-extra.1']!;
        async.elapse(const Duration(seconds: 5));
        channel.acks.add('private-extra.1');
        channel.frames.add(const InboundFrame(name: 'nexo_account_changed', data: 'late'));
        expect(frames, isEmpty);
        channels.refresh();
        channels.refresh();
        expect(client.bindings['private-extra.1'], 2);
        expect(channel.subscriptions, 2);
        channel.acks.add('private-extra.1');
        channel.frames.add(const InboundFrame(name: 'nexo_account_changed', data: 'fresh'));
        async.elapse(const Duration(seconds: 5));
        expect(frames.single.data, 'fresh');
        expect(client.connects, 0);
        expect(client.primaryBindings, 0);
        async.flushMicrotasks();
      });
    } finally {
      await manager.disconnected();
      await channels.close();
      await client.close();
    }
  });

  test('desired channel names are bounded private names', () async {
    final PusherChannelSet channels = PusherChannelSet(maxChannels: 2);
    expect(() => channels.replace(<String>['public-one']), throwsFormatException);
    expect(() => channels.replace(<String>['private-a', 'private-b', 'private-c']), throwsStateError);
    await channels.close();
    expect(channels.refresh, throwsStateError);
  });

  test('a timed-out subscription ignores late acknowledgements until a new connection', () async {
    final PusherChannelSet channels = PusherChannelSet()..replace(<String>['private-extra.1']);
    final _Client client = _Client();
    final List<InboundFrame> frames = <InboundFrame>[];
    final List<String> confirmed = <String>[];
    final List<Object?> failures = <Object?>[];
    final PusherAdditionalChannels manager = PusherAdditionalChannels(
      channelSet: channels,
      client: client,
      onFrame: frames.add,
      onSubscribed: confirmed.add,
      ackTimeout: const Duration(seconds: 5),
      onFailure: failures.add,
    );
    try {
      fakeAsync((FakeAsync async) {
        manager.connected();
        final _Channel channel = client.channels['private-extra.1']!;
        async.elapse(const Duration(seconds: 5));
        expect(failures.single, isA<TimeoutException>());
        expect(channel.unsubscriptions, 1);
        channel.acks.add('private-extra.1');
        channel.frames.add(const InboundFrame(name: 'private_response', data: 'late'));
        expect(confirmed, isEmpty);
        expect(frames, isEmpty);
        expect(client.connects, 0);
        expect(client.primaryBindings, 0);
      });

      await manager.disconnected();
      manager.connected();
      final _Channel channel = client.channels['private-extra.1']!;
      expect(channel.subscriptions, 2);
      channel.acks.add('private-extra.1');
      channel.frames.add(const InboundFrame(name: 'private_response', data: 'fresh'));
      expect(confirmed, <String>['private-extra.1']);
      expect(frames.single.data, 'fresh');
      expect(failures, hasLength(1));
    } finally {
      await manager.disconnected();
      await channels.close();
      await client.close();
    }
  });
}

final class _Client implements PusherClientAdapter, PusherAdditionalChannelAdapter {
  final Map<String, _Channel> channels = <String, _Channel>{};
  final Map<String, int> bindings = <String, int>{};
  int connects = 0;
  int primaryBindings = 0;
  @override
  Future<void> connect() async {
    connects++;
  }

  @override
  Future<void> disconnect() async {}
  @override
  Future<void> recycle() async {}
  @override
  Stream<PusherChannelsClientLifeCycleState> get lifecycleStream => const Stream<PusherChannelsClientLifeCycleState>.empty();
  @override
  void registerConnectionErrorHandler(void Function(Object?, void Function()) handler) {}
  @override
  PusherChannelBinding bindChannel({required void Function(Object?) onAuthFailed}) {
    primaryBindings++;
    throw UnimplementedError();
  }

  @override
  PusherChannelBinding bindAdditionalChannel(String name, {required void Function(Object?) onAuthFailed}) {
    bindings.update(name, (int count) => count + 1, ifAbsent: () => 1);
    final _Channel channel = channels.putIfAbsent(name, _Channel.new)..failAuth = onAuthFailed;
    return channel.binding;
  }

  Future<void> close() async {
    for (final _Channel channel in channels.values) {
      await channel.close();
    }
  }
}

final class _Channel {
  final StreamController<InboundFrame> frames = StreamController<InboundFrame>.broadcast(sync: true);
  final StreamController<String> acks = StreamController<String>.broadcast(sync: true);
  final StreamController<String> errors = StreamController<String>.broadcast(sync: true);
  late void Function(Object?) failAuth;
  int subscriptions = 0;
  int unsubscriptions = 0;
  PusherChannelBinding get binding => PusherChannelBinding(
    frames: frames.stream,
    subscriptionSucceeded: acks.stream,
    subscriptionErrors: errors.stream,
    subscribe: () => subscriptions++,
    unsubscribe: () => unsubscriptions++,
  );
  Future<void> close() async {
    await frames.close();
    await acks.close();
    await errors.close();
  }
}
