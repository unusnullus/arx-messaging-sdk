// AM-1809 Phase 0 spike 1 — the libsignal bridge, called from Dart.
//
// Rust ↔ Rust must negotiate PQXDH + SPQR (version 4). A bundle without a
// Kyber key, which is what a Dart 0.7.4 client's bundle looks like, is
// refused. Rust × Dart 0.7.4 on real records is
// dart_fixture_test.dart (frozen vectors).

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:test/test.dart';

import 'package:arx_signal_rust/testing.dart';

void main() {
  setUpAll(initArxSignalRust);

  test('Rust ↔ Rust negotiates PQXDH + SPQR (version 4)', () async {
    final alice = await RustDevice.create('alice');
    final bob = await RustDevice.create('bob');

    await alice.startSession(bob.address, bob.bundle());
    final first = await alice.send(bob.address, 'hello bob');
    expect(first.kind, SignalMessageKind.preKey);
    expect(first.messageVersion, 4);
    expect(await bob.receive(alice.address, first.kind, first.ciphertext), 'hello bob');

    for (var i = 0; i < 10; i++) {
      final b = await bob.send(alice.address, 'b$i');
      expect(b.kind, SignalMessageKind.whisper);
      expect(await alice.receive(bob.address, b.kind, b.ciphertext), 'b$i');
      final a = await alice.send(bob.address, 'a$i');
      expect(await bob.receive(alice.address, a.kind, a.ciphertext), 'a$i');
    }

    final info = await alice.sessionWith(bob.address);
    expect(info.sessionVersion, 4);
    expect(info.hasPqRatchetState, isTrue);
  });

  test('a bundle without a Kyber key is refused', () async {
    final alice = await RustDevice.create('alice');
    final bob = await RustDevice.create('bob', withKyber: false);

    await expectLater(
      alice.startSession(bob.address, bob.bundle()),
      throwsA(isA<SignalBridgeError>().having((e) => e.kind, 'kind', SignalErrorKind.missingKyberPreKey)),
    );
    expect(alice.sessions, isEmpty);
    expect(alice.identities, isEmpty);
  });

  test('errors arrive as SignalBridgeError with a kind', () async {
    final alice = await RustDevice.create('alice');
    final bob = await RustDevice.create('bob');
    expect(
      () => encrypt(store: alice.snapshot(), remote: bob.address, plaintext: [1]),
      throwsA(isA<SignalBridgeError>().having((e) => e.kind, 'kind', SignalErrorKind.noSession)),
    );
  });
}
