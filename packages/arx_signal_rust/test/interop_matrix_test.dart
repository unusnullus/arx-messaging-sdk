// AM-1809 Phase 0 spike 5 — mixed-fleet interop matrix.
//
// Every scenario runs for every engine pairing (Dart 0.7.4 × Rust v0.74.1).
// "Rust" is native (FRB) under `dart test` and WASM (wasm-bindgen) under
// `dart test -p chrome|firefox|safari`, so one file covers Dart × native,
// Dart × WASM, native × native and WASM × WASM. Native × WASM cannot share a
// process; cross_runtime_test.dart covers it with transcripts.
//
// Scenarios: 1:1 first message + ongoing ratchet (with out-of-order
// delivery), simultaneous initiation, sibling devices of one account, and
// Sender Key groups (Dart sender keys, SKDM over the engine's 1:1 session).
//
//   dart test test/interop_matrix_test.dart
//   dart test -p chrome,firefox test/interop_matrix_test.dart   (tool/build_web.sh first)

import 'dart:convert';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' as dart;
import 'package:test/test.dart';

import 'support/peers.dart';

const _engines = Engine.values;

Future<void> _connect(Peer initiator, Peer responder) async {
  await initiator.startSession(responder.address, await responder.nextBundle());
}

/// Sends [text] from [a] to [b] and checks it arrives intact.
Future<Envelope> _deliver(Peer a, Peer b, String text) async {
  final m = await a.sendText(b.address, text);
  expect(await b.receiveText(a.address, m), text, reason: '${a.label} → ${b.label}');
  return m;
}

void main() {
  setUpAll(initArxSignalRust);

  group('1:1 first message + ongoing ratchet', () {
    for (final i in _engines) {
      for (final r in _engines) {
        test('${i.name} → ${r.name}', () async {
          final alice = await makePeer(i, 'alice');
          final bob = await makePeer(r, 'bob');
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
            if (p is RustPeer) {
              final other = p == alice ? bob : alice;
              expect((await p.session(other.address)).hasPqRatchetState, version == 4, reason: 'SPQR state on ${p.label}');
            }
          }
        });
      }
    }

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
    for (final a in _engines) {
      for (final b in _engines) {
        test('${a.name} ⇄ ${b.name}', () async {
          final alice = await makePeer(a, 'alice');
          final bob = await makePeer(b, 'bob');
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
      }
    }
  });

  group('sibling devices of one account', () {
    for (final a1 in _engines) {
      for (final a2 in _engines) {
        for (final b in _engines) {
          test('alice.1 ${a1.name}, alice.2 ${a2.name}, bob ${b.name}', () async {
            final alice1 = await makePeer(a1, 'alice', deviceId: 1);
            final alice2 = await makePeer(a2, 'alice', deviceId: 2);
            final bob = await makePeer(b, 'bob');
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
        }
      }
    }
  });

  group('Sender Key group (Dart sender keys, SKDM over the 1:1 engine)', () {
    const groupId = 'arx-group-0001';
    for (final s in _engines) {
      test('sender ${s.name} → members dart + rust', () async {
        final sender = await makePeer(s, 'alice');
        final members = [await makePeer(Engine.dart, 'bob'), await makePeer(Engine.rust, 'carol')];
        final senderName = dart.SenderKeyName(groupId, dart.SignalProtocolAddress(sender.address.name, sender.address.deviceId));
        final skdm = await dart.GroupSessionBuilder(sender.senderKeys).create(senderName);

        for (final m in members) {
          await _connect(sender, m);
          final wire = await sender.send(m.address, skdm.serialize());
          await dart.GroupSessionBuilder(
            m.senderKeys,
          ).process(senderName, dart.SenderKeyDistributionMessageWrapper.fromSerialized(await m.receive(sender.address, wire)));
        }

        final cipher = dart.GroupCipher(sender.senderKeys, senderName);
        for (var n = 0; n < 5; n++) {
          final g = await cipher.encrypt(Uint8List.fromList(utf8.encode('group $n')));
          for (final m in members) {
            final plain = await dart.GroupCipher(m.senderKeys, senderName).decrypt(g);
            expect(utf8.decode(plain), 'group $n', reason: m.label);
          }
        }
      });
    }
  });

  // Found by this matrix: Ed25519 verify in libsignal_protocol_dart 0.7.4
  // (ed25519.dart, `signature[63] &= 0x7F`) clears the sign bit of the
  // caller's signature buffer. That bit is the identity key's Edwards sign
  // bit, so for about half of all identity keys every signature is changed by
  // one Dart verify, and fails when the same bytes are verified again, by
  // Dart or by Rust. Production decodes each bundle fresh, but Phase 1 code
  // that hands one buffer to both engines (identity signing, bundle handling)
  // must pass Dart a copy.
  test('Dart 0.7.4 verify modifies the signature buffer it is given', () async {
    final message = Uint8List.fromList(utf8.encode('signed prekey'));
    for (var n = 0; n < 64; n++) {
      final id = generateIdentityKeyPair();
      final sig = identitySign(identityKeyPair: id.keyPair, message: message);
      if (sig[63] & 0x80 == 0) continue;
      final key = dart.Curve.decodePoint(id.publicKey, 0);
      expect(dart.Curve.verifySignature(key, message, sig), isTrue);
      expect(sig[63] & 0x80, 0, reason: 'sign bit cleared in place');
      expect(dart.Curve.verifySignature(key, message, sig), isFalse);
      expect(identityVerify(publicKey: id.publicKey, message: message, signature: sig), isFalse);
      return;
    }
    fail('no identity key with the sign bit set in 64 tries');
  });
}
