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
  Scenario('Bundle without Kyber is refused', _bundleWithoutKyber),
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

/// A bundle without a Kyber key (what a Dart 0.7.4 client published) starts
/// no session.
Future<String> _bundleWithoutKyber() async {
  final alice = await RustDevice.create('alice');
  final bob = await RustDevice.create('bob', withKyber: false);
  try {
    await alice.startSession(bob.address, bob.bundle());
  } on SignalBridgeError catch (e) {
    check(e.kind == SignalErrorKind.missingKyberPreKey, 'refused with ${e.kind.name}');
    return 'refused: ${e.kind.name}';
  }
  throw ScenarioFailure('a session was started without a Kyber key');
}
