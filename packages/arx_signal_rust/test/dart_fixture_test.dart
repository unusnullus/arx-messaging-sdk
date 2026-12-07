// AM-1809 Phase 0 spike 3 — in-place migration from frozen records. The CypherKey
// blobs in test/fixtures/dart_0_7_4_state.json were written by the Dart
// libsignal client 0.7.4 (the one the Rust engine replaced) and are loaded here
// as they are. Messages that were in flight still decrypt, the session keeps
// going both ways on X3DH v3, and a Dart-started PreKey message is accepted.
// The same check in Rust is rust/tests/dart_state_compat.rs.

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:arx_signal_rust/testing.dart';
import 'package:test/test.dart';

Uint8List _b(Object? base64Text) => base64.decode(base64Text as String);

SignalAddress _addr(String name) => SignalAddress(name: name, deviceId: 1);

RustDevice _device(Map<String, dynamic> doc, String name) {
  final d = (doc['devices'] as Map<String, dynamic>)[name] as Map<String, dynamic>;
  Map<SignalAddress, Uint8List> byAddress(String key) => {
    for (final r in (d[key] as List).cast<Map<String, dynamic>>())
      SignalAddress(name: r['name'] as String, deviceId: r['device_id'] as int): _b(r['record']),
  };
  Map<int, Uint8List> byId(String key) => {for (final r in (d[key] as List).cast<Map<String, dynamic>>()) r['id'] as int: _b(r['record'])};
  return RustDevice.fromRecords(
    address: _addr(name),
    identityKeyPair: _b(d['identity_key_pair']),
    publicKey: _b(d['public_key']),
    registrationId: d['registration_id'] as int,
    sessions: byAddress('sessions'),
    identities: byAddress('identities'),
    preKeys: byId('pre_keys'),
    signedPreKeys: byId('signed_pre_keys'),
  );
}

Uint8List _inFlight(Map<String, dynamic> doc, String label, {required String plaintext}) {
  final e = (doc['in_flight'] as List).cast<Map<String, dynamic>>().firstWhere((e) => e['label'] == label);
  expect(e['plaintext'], plaintext);
  return _b(e['ciphertext']);
}

void main() {
  setUpAll(initArxSignalRust);

  late Map<String, dynamic> doc;
  setUp(() => doc = jsonDecode(File('test/fixtures/dart_0_7_4_state.json').readAsStringSync()) as Map<String, dynamic>);

  test('Dart records load into Rust; in-flight messages decrypt and the session goes on', testOn: 'vm', () async {
    final alice = _device(doc, 'alice');
    final bob = _device(doc, 'bob');

    // Alice's two messages and Bob's one were in flight when the records were
    // written; they arrive newest first.
    expect(
      await bob.receive(_addr('alice'), SignalMessageKind.whisper, _inFlight(doc, 'alice_to_bob_second', plaintext: 'alice pending 2')),
      'alice pending 2',
    );
    expect(
      await bob.receive(_addr('alice'), SignalMessageKind.whisper, _inFlight(doc, 'alice_to_bob_first', plaintext: 'alice pending 1')),
      'alice pending 1',
    );
    expect(
      await alice.receive(_addr('bob'), SignalMessageKind.whisper, _inFlight(doc, 'bob_to_alice', plaintext: 'bob pending 1')),
      'bob pending 1',
    );

    // Both sides now run on Rust and keep talking on the Dart session (v3).
    for (var i = 0; i < 4; i++) {
      final fromBob = await bob.send(_addr('alice'), 'rust bob $i');
      expect(fromBob.kind, SignalMessageKind.whisper);
      expect(fromBob.messageVersion, 3);
      expect(await alice.receive(_addr('bob'), fromBob.kind, fromBob.ciphertext), 'rust bob $i');
      final fromAlice = await alice.send(_addr('bob'), 'rust alice $i');
      expect(fromAlice.messageVersion, 3);
      expect(await bob.receive(_addr('alice'), fromAlice.kind, fromAlice.ciphertext), 'rust alice $i');
    }

    for (final (device, peer) in [(alice, 'bob'), (bob, 'alice')]) {
      final info = await device.sessionWith(_addr(peer));
      expect(info.sessionVersion, 3);
      expect(info.hasPqRatchetState, isFalse);
    }
  });

  test('a PreKey message Dart wrote is accepted by the migrated recipient', testOn: 'vm', () async {
    final bob = _device(doc, 'bob');
    final first = _inFlight(doc, 'carol_to_bob_prekey', plaintext: 'carol first contact');
    expect(await bob.receive(_addr('carol'), SignalMessageKind.preKey, first), 'carol first contact');
    expect((await bob.sessionWith(_addr('carol'))).sessionVersion, 3);

    final reply = await bob.send(_addr('carol'), 'welcome');
    expect(reply.messageVersion, 3);
    final carol = _device(doc, 'carol');
    expect(await carol.receive(_addr('bob'), reply.kind, reply.ciphertext), 'welcome');
  });
}
