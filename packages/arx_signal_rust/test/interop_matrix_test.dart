// AM-1809 Phase 0 spike 5 — interop scenarios between Rust devices.
//
// "Rust" is native (FRB) under `dart test` and WASM (wasm-bindgen) under
// `dart test -p chrome|firefox|safari`, so one file covers native × native and
// WASM × WASM. Native × WASM cannot share a process; cross_runtime_test.dart
// covers it with transcripts. Rust × Dart 0.7.4 is covered by the frozen
// vectors of dart_fixture_test.dart and rust/tests/dart_state_compat.rs.
//
// Scenarios: 1:1 first message + ongoing ratchet (with out-of-order
// delivery), simultaneous initiation and sibling devices of one account.
//
//   dart test test/interop_matrix_test.dart
//   dart test -p chrome,firefox test/interop_matrix_test.dart   (tool/build_web.sh first)

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:test/test.dart';

import 'support/peers.dart';

Future<void> _connect(RustPeer initiator, RustPeer responder) async {
  await initiator.startSession(responder.address, await responder.nextBundle());
}

/// Sends [text] from [a] to [b] and checks it arrives intact.
Future<Envelope> _deliver(RustPeer a, RustPeer b, String text) async {
  final m = await a.sendText(b.address, text);
  expect(await b.receiveText(a.address, m), text, reason: '${a.label} → ${b.label}');
  return m;
}

void main() {
  setUpAll(initArxSignalRust);

  group('1:1 first message + ongoing ratchet', () {
    test('rust → rust', () async {
      final alice = await RustPeer.create('alice');
      final bob = await RustPeer.create('bob');
      final version = expectedVersion(alice, bob);
      await _connect(alice, bob);

      // Three messages before any reply: all PreKey messages.
      final early = [for (var n = 0; n < 3; n++) await alice.sendText(bob.address, 'early $n')];
      for (final m in early) {
        expect(m.kind, SignalMessageKind.preKey);
        expect(m.version, version);
      }
      // Delivered out of order.
      for (final n in [2, 0, 1]) {
        expect(await bob.receiveText(alice.address, early[n]), 'early $n');
      }

      for (var n = 0; n < 10; n++) {
        final reply = await _deliver(bob, alice, 'bob $n');
        expect(reply.kind, SignalMessageKind.whisper);
        await _deliver(alice, bob, 'alice $n');
      }

      // A burst on one side, delivered newest first.
      final burst = [for (var n = 0; n < 5; n++) await bob.sendText(alice.address, 'burst $n')];
      for (var n = 4; n >= 0; n--) {
        expect(await alice.receiveText(bob.address, burst[n]), 'burst $n');
      }

      expect(await alice.sessionVersion(bob.address), version);
      expect(await bob.sessionVersion(alice.address), version);
      for (final p in [alice, bob]) {
        final other = p == alice ? bob : alice;
        expect((await p.session(other.address)).hasPqRatchetState, version == 4, reason: 'SPQR state on ${p.label}');
      }
    });

    test('rust → rust without a Kyber key in the bundle gives X3DH', () async {
      final alice = await RustPeer.create('alice');
      final bob = await RustPeer.create('bob')
        ..kyber = false;
      await _connect(alice, bob);
      final m = await _deliver(alice, bob, 'hi');
      expect(m.version, 3);
      await _deliver(bob, alice, 'back');
      expect(await alice.sessionVersion(bob.address), 3);
    });

    test('rust → rust on the Kyber last-resort key', () async {
      final bob = await RustPeer.create('bob');
      // Use up the one-time Kyber keys.
      for (var n = 0; n < 4; n++) {
        await bob.nextBundle();
      }
      for (final name in ['alice', 'carol']) {
        final bundle = await bob.nextBundle();
        expect(bundle.kyberPreKeyId, RustPeer.lastResortKyberId);
        final p = await RustPeer.create(name);
        await p.startSession(bob.address, bundle);
        expect((await _deliver(p, bob, 'from $name')).version, 4);
      }
      expect(bob.kyberPreKeys, contains(RustPeer.lastResortKyberId));
    });
  });

  group('simultaneous initiation', () {
    test('rust ⇄ rust', () async {
      final alice = await RustPeer.create('alice');
      final bob = await RustPeer.create('bob');
      final aliceBundle = await alice.nextBundle();
      final bobBundle = await bob.nextBundle();
      await alice.startSession(bob.address, bobBundle);
      await bob.startSession(alice.address, aliceBundle);

      final fromAlice = await alice.sendText(bob.address, 'a0');
      final fromBob = await bob.sendText(alice.address, 'b0');
      expect(await bob.receiveText(alice.address, fromAlice), 'a0');
      expect(await alice.receiveText(bob.address, fromBob), 'b0');

      // Both keep talking; each side settles on a session the other has.
      for (var n = 1; n < 6; n++) {
        await _deliver(alice, bob, 'a$n');
        await _deliver(bob, alice, 'b$n');
      }
    });
  });

  group('sibling devices of one account', () {
    test('alice.1, alice.2 and bob on rust', () async {
      final alice1 = await RustPeer.create('alice', deviceId: 1);
      final alice2 = await RustPeer.create('alice', deviceId: 2);
      final bob = await RustPeer.create('bob');
      await _connect(alice1, alice2);
      await _connect(alice1, bob);
      await _connect(alice2, bob);
      // The responder has a session once the first message arrives.
      await _deliver(alice1, alice2, 'hello sibling');
      await _deliver(alice1, bob, 'hello from 1');
      await _deliver(alice2, bob, 'hello from 2');

      // Alice's message fans out to the peer and to her sibling.
      for (var n = 0; n < 3; n++) {
        await _deliver(alice1, bob, 'a1 $n');
        await _deliver(alice1, alice2, 'a1 mirror $n');
        // Bob replies to every device of the account.
        await _deliver(bob, alice1, 'bob $n');
        await _deliver(bob, alice2, 'bob $n');
        await _deliver(alice2, bob, 'a2 $n');
        await _deliver(alice2, alice1, 'a2 mirror $n');
      }
      expect(await alice1.sessionVersion(alice2.address), expectedVersion(alice1, alice2));
      expect(await bob.sessionVersion(alice1.address), expectedVersion(alice1, bob));
      expect(await bob.sessionVersion(alice2.address), expectedVersion(alice2, bob));
    });
  });
}
