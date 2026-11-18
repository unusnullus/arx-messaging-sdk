import 'dart:async';
import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto_messaging.dart';
import 'package:test/test.dart';

import 'signal_test_helper.dart';

void main() {
  late SignalSessionPair pair;
  late Uint8List ciphertext;
  late SignalDecryptionService service;
  late _Events events;
  setUp(() async {
    pair = await createSessionPair();
    ciphertext = await SignalEncryptionService(
      protocolStore: pair.aliceStore,
    ).encryptBytes(Uint8List.fromList(<int>[1, 2]), pair.bobAddress);
    events = _Events();
    service = SignalDecryptionService(protocolStore: pair.bobStore, eventSink: events);
  });
  Future<void> prepare(_Boundary boundary, {FutureOr<Uint8List> Function(DecryptionResult)? seal}) => service.prepareReceive(
    ciphertext,
    pair.aliceAddress,
    boundary: boundary,
    normalizeAndSeal: seal ?? (_) => Uint8List.fromList(<int>[3]),
  );

  test('preflight refusal is synchronous and never invokes cipher or sealer', () async {
    final StateError error = StateError('preflight');
    expect(() => prepare(_Boundary((_) async => fail('persist called'), preflight: () => throw error)), throwsA(same(error)));
    expect(await pair.bobStore.containsSession(pair.aliceAddress), isFalse);
    expect(events.values, isEmpty);
  });

  test('missing callback invocation is refused', () async {
    await expectLater(prepare(_Boundary((_) async {})), throwsStateError);
    expect(events.values, isEmpty);
  });

  test('duplicate invocation cannot be swallowed into successful completion', () async {
    await expectLater(
      prepare(
        _Boundary((Future<Uint8List> Function() callback) async {
          await callback();
          expect(callback, throwsStateError);
        }),
      ),
      throwsStateError,
    );
    expect(events.values, isEmpty);
  });

  test('original callback error and stack survive a boundary swallowing or replacing it', () async {
    final ArgumentError failure = ArgumentError('seal');
    final StackTrace stack = StackTrace.fromString('fixture-seal-stack');
    for (final bool replace in <bool>[false, true]) {
      // No cipher work in this case: exercise the first parse error itself so
      // the same service/store can be used twice without ratchet mutation.
      final StateError wrapped = StateError('boundary error');
      ciphertext = Uint8List(0);
      Object? original;
      StackTrace? originalStack;
      try {
        await prepare(
          _Boundary((Future<Uint8List> Function() callback) async {
            try {
              await callback();
            } catch (error, trace) {
              original = error;
              originalStack = trace;
              if (replace) throw wrapped;
            }
          }),
        );
        fail('swallowed callback completed');
      } catch (error, trace) {
        expect(error, same(original));
        expect(trace.toString(), originalStack.toString());
      }
    }
    ciphertext = await SignalEncryptionService(protocolStore: pair.aliceStore).encryptBytes(Uint8List(1), pair.bobAddress);
    try {
      await prepare(
        _Boundary((Future<Uint8List> Function() callback) async {
          try {
            await callback();
          } catch (_) {
            /* Deliberately broken fixture boundary. */
          }
        }),
        seal: (_) => Error.throwWithStackTrace(failure, stack),
      );
      fail('swallowed sealer error completed');
    } catch (error, trace) {
      expect(error, same(failure));
      expect(trace.toString(), stack.toString());
    }
  });

  test('callback retained after successful persistence rejects without another decrypt', () async {
    late Future<Uint8List> Function() escaped;
    await prepare(
      _Boundary((Future<Uint8List> Function() callback) async {
        escaped = callback;
        await callback();
      }),
    );
    expect(escaped, throwsStateError);
    expect(events.values.whereType<PeerSecureChannelRefreshed>(), hasLength(1));
  });

  test('return before in-flight sealer completes revokes output without unhandled errors', () async {
    final Completer<void> sealing = Completer<void>();
    final Completer<void> release = Completer<void>();
    late Future<Uint8List> detached;
    await expectLater(
      prepare(
        _Boundary((Future<Uint8List> Function() callback) async {
          detached = callback();
          await sealing.future;
        }),
        seal: (_) async {
          sealing.complete();
          await release.future;
          return Uint8List(1);
        },
      ),
      throwsStateError,
    );
    release.complete();
    await expectLater(detached, throwsStateError);
    expect(events.values, isEmpty);
  });

  test('the boundary receives owned sealed bytes even if the sealer retains its buffer', () async {
    final Uint8List sealed = Uint8List.fromList(<int>[3, 4]);
    await prepare(
      _Boundary((Future<Uint8List> Function() callback) async {
        final Uint8List output = await callback();
        sealed.fillRange(0, sealed.length, 0);
        expect(output, <int>[3, 4]);
      }),
      seal: (_) => sealed,
    );
  });

  test('successful callback remains unpublished while persistence waits, and failure emits no refresh', () async {
    final StateError failed = StateError('barrier');
    await expectLater(
      prepare(
        _Boundary((Future<Uint8List> Function() callback) async {
          expect(await callback(), <int>[3]);
          expect(events.values, isEmpty);
          await Future<void>.value();
          throw failed;
        }),
      ),
      throwsA(same(failed)),
    );
    expect(events.values, isEmpty);
  });
}

/// Contract-violation fixture only. In-memory writes are NOT transactional;
/// browser owner integration tests establish the actual rollback guarantee.
final class _Boundary implements SignalReceivePreparationBoundary {
  _Boundary(this.action, {this.preflight});
  final Future<void> Function(Future<Uint8List> Function()) action;
  final void Function()? preflight;
  @override
  void checkCanStart() => preflight?.call();
  @override
  Future<void> persist(Future<Uint8List> Function() prepareSealed, {required void Function() checkCurrent}) async {
    checkCurrent();
    await action(prepareSealed);
    checkCurrent();
  }
}

final class _Events implements CryptoEventSink {
  final List<CryptoEvent> values = <CryptoEvent>[];
  @override
  void add(CryptoEvent event) => values.add(event);
}
