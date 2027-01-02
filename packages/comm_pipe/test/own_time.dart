import 'dart:async';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

FakeAsync? _time;

/// How long the running [testOnOwnTime] has been going, by its own time.
Duration get ownTime => _time!.elapsed;

/// A [test] whose time only goes on when everything due before has run through.
///
/// Its waits still say in which order things happen: "after 40 ms" is before a tick that is due after 300 ms. How fast the machine is
/// doesn't matter, as it does for a wait in real time. For code that waits for nothing outside the test's isolate.
void testOnOwnTime(String description, Future<void> Function() body) => test(description, () async {
  final FakeAsync time = _time = FakeAsync();
  addTearDown(() => _time = null);
  bool isOver = false;
  (Object, StackTrace)? failure;
  time.run((_) {
    unawaited(
      body().then<void>((_) {}, onError: (Object error, StackTrace trace) => failure = (error, trace)).whenComplete(() => isOver = true),
    );
  });
  while (true) {
    // In turns: a future made outside, in [setUp] or by the SDK itself, is answered outside.
    for (int turn = 0; turn < 20; turn++) {
      time.flushMicrotasks();
      await null;
    }
    if (isOver) break;
    if (time.elapsed > const Duration(minutes: 1)) fail('The test still waits after a minute of its own time.');
    time.elapse(const Duration(milliseconds: 1));
  }
  if (failure case (final Object error, final StackTrace trace)) Error.throwWithStackTrace(error, trace);
});

/// Runs by [ownTime].
class OwnStopwatch implements Stopwatch {
  @override
  Duration get elapsed => ownTime;

  @override
  Object? noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}

/// The time of day, which goes on by [ownTime] in a [testOnOwnTime]. In any other test it is the real one.
class OwnClock implements Clock {
  static final DateTime _start = DateTime.now();

  @override
  Future<DateTime> now() async => _time == null ? DateTime.now() : _start.add(ownTime);
}
