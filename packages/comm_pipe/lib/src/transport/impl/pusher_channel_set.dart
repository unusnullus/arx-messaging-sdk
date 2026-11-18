import 'dart:async';

/// Additional private subscriptions on the existing connection. The primary
/// subscription is managed separately, so auxiliary authorization failures
/// cannot make an established messaging/call connection appear disconnected.
final class PusherChannelSet {
  PusherChannelSet({this.maxChannels = 16});

  final int maxChannels;
  final StreamController<Set<String>> _changes = StreamController<Set<String>>.broadcast(sync: true);
  Set<String> _channels = const <String>{};

  Set<String> get channels => _channels;
  Stream<Set<String>> get changes => _changes.stream;

  void replace(Iterable<String> channels) {
    final Set<String> next = Set<String>.of(channels);
    if (next.length > maxChannels) throw StateError('Too many private subscriptions');
    for (final String name in next) {
      if (name.length > 200 || !RegExp(r'^private-[A-Za-z0-9_.:-]+$').hasMatch(name)) {
        throw const FormatException('Invalid private channel name');
      }
    }
    if (_changes.isClosed) throw StateError('Subscriptions are closed');
    if (next.length == _channels.length && _channels.containsAll(next)) return;
    _channels = Set<String>.unmodifiable(next);
    _changes.add(_channels);
  }

  /// Reconcile failed subscriptions even when the desired names have not changed.
  void refresh() {
    if (_changes.isClosed) throw StateError('Subscriptions are closed');
    _changes.add(_channels);
  }

  Future<void> close() => _changes.close();
}
