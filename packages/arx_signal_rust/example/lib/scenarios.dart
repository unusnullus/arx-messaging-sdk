import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:arx_signal_rust/testing.dart';

/// One spike check, run identically by the app screen and integration_test.
class Scenario {
  const Scenario(this.name, this.run);

  final String name;

  /// Returns a one-line summary; throws on failure.
  final Future<String> Function() run;
}

class ScenarioFailure implements Exception {
  ScenarioFailure(this.message);
  final String message;
  @override
  String toString() => message;
}

void check(bool ok, String what) {
  if (!ok) throw ScenarioFailure(what);
}

final scenarios = <Scenario>[
  Scenario('Rust ↔ Rust: PQXDH + SPQR', _rustToRust),
  Scenario('Rust ↔ Rust: X3DH (bundle without Kyber)', _rustToRustX3dh),
];

Future<String> _rustToRust() async {
  final sw = Stopwatch()..start();
  final alice = await RustDevice.create('alice');
  final bob = await RustDevice.create('bob');
  final keygenMs = sw.elapsedMilliseconds;

  await alice.startSession(bob.address, bob.bundle());
  final first = await alice.send(bob.address, 'hello bob');
  check(first.kind == SignalMessageKind.preKey, 'first message is PreKey');
  check(first.messageVersion == 4, 'first message v${first.messageVersion}');
  check(await bob.receive(alice.address, first.kind, first.ciphertext) == 'hello bob', 'bob decrypts');
  final handshakeMs = sw.elapsedMilliseconds - keygenMs;

  for (var i = 0; i < 20; i++) {
    final b = await bob.send(alice.address, 'b$i');
    check(await alice.receive(bob.address, b.kind, b.ciphertext) == 'b$i', 'alice decrypts b$i');
    final a = await alice.send(bob.address, 'a$i');
    check(await bob.receive(alice.address, a.kind, a.ciphertext) == 'a$i', 'bob decrypts a$i');
  }
  final info = await alice.sessionWith(bob.address);
  check(info.sessionVersion == 4, 'session v${info.sessionVersion}');
  check(info.hasPqRatchetState, 'SPQR state present');
  return 'v4 + SPQR, 41 msgs; keygen (2 devices, 100 EC + 11 Kyber each) '
      '${keygenMs}ms, handshake ${handshakeMs}ms, total ${sw.elapsedMilliseconds}ms';
}

/// A bundle without a Kyber key (what a Dart 0.7.4 client published) gives
/// X3DH, session version 3, in both directions.
Future<String> _rustToRustX3dh() async {
  final alice = await RustDevice.create('alice', withKyber: false);
  final bob = await RustDevice.create('bob', withKyber: false);
  await alice.startSession(bob.address, bob.bundle());
  final first = await alice.send(bob.address, 'hi bob');
  check(first.kind == SignalMessageKind.preKey, 'first message is PreKey');
  check(first.messageVersion == 3, 'first message v${first.messageVersion}');
  check(await bob.receive(alice.address, first.kind, first.ciphertext) == 'hi bob', 'bob decrypts PreKey message');
  final reply = await bob.send(alice.address, 'hi alice');
  check(reply.messageVersion == 3, 'reply v${reply.messageVersion}');
  check(await alice.receive(bob.address, reply.kind, reply.ciphertext) == 'hi alice', 'alice decrypts reply');
  return 'v3 both ways';
}
