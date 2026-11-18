import 'dart:async';

import 'package:signal_crypto/src/protocol/session_crypto_mutex.dart';
import 'package:test/test.dart';

void main() {
  group('PerKeyMutex', () {
    test('caught nested same or different key poisons guarded work', () async {
      for (final String nested in <String>['peer', 'other']) {
        final PerKeyMutex mutex = PerKeyMutex();
        await expectLater(
          mutex.runGuarded<void>('peer', (void Function() checkCurrent) async {
            await expectLater(mutex.run<void>(nested, () async => fail('nested ran')), throwsStateError);
            expect(checkCurrent, throwsStateError);
          }),
          throwsStateError,
        );
        await mutex.run<void>('peer', () async {});
        expect(mutex.isBusy('peer'), isFalse);
      }
    });

    test('escaped guarded zone stays revoked, while outside different keys progress', () async {
      final PerKeyMutex mutex = PerKeyMutex();
      final Completer<void> entered = Completer<void>();
      final Completer<void> gate = Completer<void>();
      late Future<void> Function() escaped;
      final Future<void> guarded = mutex.runGuarded<void>('peer', (_) async {
        escaped = Zone.current.bindCallback(() => mutex.run<void>('other', () async => fail('escaped ran')));
        entered.complete();
        await gate.future;
      });
      await entered.future;
      await mutex.run<void>('other', () async {});
      gate.complete();
      await guarded;
      await expectLater(escaped, throwsStateError);
      await mutex.run<void>('peer', () async {});
    });

    test('serializes same-key operations in FIFO order (no interleave)', () async {
      final PerKeyMutex mutex = PerKeyMutex();
      final List<String> events = <String>[];
      final Completer<void> gate = Completer<void>();

      // First op holds the key until `gate` completes.
      final Future<void> first = mutex.run<void>('peer', () async {
        events.add('1-start');
        await gate.future;
        events.add('1-end');
      });
      // Second op for the SAME key, submitted while the first is in flight.
      final Future<void> second = mutex.run<void>('peer', () async {
        events.add('2-start');
        events.add('2-end');
      });

      // Let the event loop turn: the second op must NOT have started yet.
      await Future<void>.delayed(Duration.zero);
      expect(events, equals(<String>['1-start']), reason: 'second waits for first to release the key');

      gate.complete();
      await Future.wait(<Future<void>>[first, second]);
      expect(events, equals(<String>['1-start', '1-end', '2-start', '2-end']));
    });

    test('runs different keys concurrently (no cross-key serialization)', () async {
      final PerKeyMutex mutex = PerKeyMutex();
      final Completer<void> blockA = Completer<void>();
      final List<String> events = <String>[];

      final Future<void> a = mutex.run<void>('A', () async {
        events.add('A-start');
        await blockA.future; // A stays in flight, holding key 'A'
        events.add('A-end');
      });
      final Future<void> b = mutex.run<void>('B', () async {
        events.add('B');
      });

      // B completes even though A is still holding its own key.
      await b;
      expect(events, contains('B'));
      expect(events, isNot(contains('A-end')), reason: 'B is not queued behind A');

      blockA.complete();
      await a;
      expect(events, containsAll(<String>['A-start', 'A-end', 'B']));
    });

    test('a failing op does not block the next same-key waiter', () async {
      final PerKeyMutex mutex = PerKeyMutex();
      final List<String> events = <String>[];

      final Future<void> failing = mutex.run<void>('peer', () async {
        events.add('fail-run');
        throw StateError('boom');
      });
      final Future<void> next = mutex.run<void>('peer', () async {
        events.add('next-run');
      });

      await expectLater(failing, throwsA(isA<StateError>()));
      await next;
      expect(events, equals(<String>['fail-run', 'next-run']), reason: 'the next waiter still runs after a failure');
    });

    test('returns the action result and self-releases the key when idle', () async {
      final PerKeyMutex mutex = PerKeyMutex();
      final int result = await mutex.run<int>('peer', () async => 42);
      expect(result, equals(42));
      expect(mutex.isBusy('peer'), isFalse, reason: 'the entry self-removes when no op is queued');
    });
  });
}
