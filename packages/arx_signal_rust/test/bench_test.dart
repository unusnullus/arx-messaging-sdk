// AM-1809 Phase 0 spike 2 — timings through the whole Dart API: FRB on the
// VM, the wasm-bindgen layer in browsers (including the Dart <-> JS object
// conversion the app pays). Same workload as the spike 1 device table.
//
//   dart test --run-skipped -t bench -p vm,chrome,firefox,safari test/bench_test.dart

import 'dart:convert';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:test/test.dart';

import 'support/peers.dart';

double _median(List<double> v) => (v..sort())[v.length ~/ 2];

void main() {
  setUpAll(initArxSignalRust);

  test('spike 1 workload, median of 9', tags: 'bench', () async {
    final keygen = <double>[], handshake = <double>[], messages = <double>[], prekeys = <double>[];
    for (var round = 0; round < 9; round++) {
      final sw = Stopwatch()..start();
      final alice = await RustPeer.create('alice');
      final bob = await RustPeer.create('bob');
      final t1 = sw.elapsedMicroseconds;
      await alice.startSession(bob.address, await bob.nextBundle());
      final first = await alice.sendText(bob.address, 'hello');
      await bob.receiveText(alice.address, first);
      final t2 = sw.elapsedMicroseconds;
      for (var n = 0; n < 40; n++) {
        final (from, to) = n.isEven ? (bob, alice) : (alice, bob);
        final m = await from.sendText(to.address, 'm$n');
        await to.receiveText(from.address, m);
      }
      final t3 = sw.elapsedMicroseconds;
      generatePreKeys(startId: 1, count: 100);
      final t4 = sw.elapsedMicroseconds;
      keygen.add(t1 / 1000);
      handshake.add((t2 - t1) / 1000);
      messages.add((t3 - t1) / 1000);
      prekeys.add((t4 - t3) / 1000);
    }
    String f(List<double> v) => _median(v).toStringAsFixed(1);
    print(
      'ARX_BENCH ${jsonEncode({'keygen_2_devices_ms': f(keygen), 'pqxdh_handshake_ms': f(handshake), 'messages_41_total_ms': f(messages), 'one_time_prekeys_100_ms': f(prekeys)})}',
    );
  });
}
