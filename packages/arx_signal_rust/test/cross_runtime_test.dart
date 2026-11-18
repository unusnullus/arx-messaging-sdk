// AM-1809 Phase 0 spike 5 — native × WASM. The two builds cannot share a
// process, so each one writes a transcript (tool/generate_cross_runtime.sh):
// two Rust devices mid-conversation on PQXDH + SPQR, with messages still in
// flight both ways. This test loads the transcript the *other* runtime wrote
// (and its own), decrypts what is in flight and carries the conversation on.
// That proves each build reads the other's records and ciphertexts — what a
// user with the phone app and arx_web on one account relies on.
//
//   dart test test/cross_runtime_test.dart                 native reads WASM's
//   dart test -p chrome test/cross_runtime_test.dart       WASM reads native's

import 'dart:convert';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:test/test.dart';

import 'fixtures/cross_runtime_native.dart';
import 'fixtures/cross_runtime_wasm.dart';
import 'support/peers.dart';

const _isWeb = bool.fromEnvironment('dart.library.js_interop');

void main() {
  setUpAll(initArxSignalRust);

  test('write transcript', tags: 'generate', () async {
    final alice = await RustPeer.create('alice');
    final bob = await RustPeer.create('bob');
    await alice.startSession(bob.address, await bob.nextBundle());
    for (var n = 0; n < 5; n++) {
      final a = await alice.sendText(bob.address, 'a$n');
      await bob.receiveText(alice.address, a);
      final b = await bob.sendText(alice.address, 'b$n');
      await alice.receiveText(bob.address, b);
    }
    final toBob = [for (var n = 0; n < 2; n++) await alice.sendText(bob.address, 'pending a$n')];
    final toAlice = [await bob.sendText(alice.address, 'pending b0')];
    expect(toBob.first.version, 4);
    // One line the generator script picks out of the test output.
    print(
      'ARX_TRANSCRIPT ${jsonEncode({
        'runtime': _isWeb ? 'wasm' : 'native',
        'alice': alice.toJson(),
        'bob': bob.toJson(),
        'toBob': [for (final m in toBob) m.toJson()],
        'toAlice': [for (final m in toAlice) m.toJson()],
      })}',
    );
  });

  for (final (name, transcript) in [('native', crossRuntimeNative), ('wasm', crossRuntimeWasm)]) {
    test('${_isWeb ? 'wasm' : 'native'} continues a conversation $name wrote', () async {
      final t = jsonDecode(transcript) as Map<String, dynamic>;
      expect(t['runtime'], name);
      final alice = RustPeer.fromJson(t['alice'] as Map<String, dynamic>);
      final bob = RustPeer.fromJson(t['bob'] as Map<String, dynamic>);

      final toBob = [for (final m in t['toBob'] as List) Envelope.fromJson(m as Map<String, dynamic>)];
      final toAlice = [for (final m in t['toAlice'] as List) Envelope.fromJson(m as Map<String, dynamic>)];
      // In flight when the transcript was written, delivered newest first.
      expect(await bob.receiveText(alice.address, toBob[1]), 'pending a1');
      expect(await bob.receiveText(alice.address, toBob[0]), 'pending a0');
      expect(await alice.receiveText(bob.address, toAlice[0]), 'pending b0');

      for (var n = 0; n < 5; n++) {
        final a = await alice.sendText(bob.address, 'next a$n');
        expect(a.version, 4);
        expect(await bob.receiveText(alice.address, a), 'next a$n');
        final b = await bob.sendText(alice.address, 'next b$n');
        expect(await alice.receiveText(bob.address, b), 'next b$n');
      }
      for (final (p, other) in [(alice, bob), (bob, alice)]) {
        final info = await p.session(other.address);
        expect(info.sessionVersion, 4);
        expect(info.hasPqRatchetState, isTrue);
      }
    });
  }
}
