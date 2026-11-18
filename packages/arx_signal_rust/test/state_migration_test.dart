// AM-1809 Phase 0 spike 3 — in-place migration, live: Bob updates to the Rust
// engine mid-conversation and Rust loads his Dart 0.7.4 records as they are,
// while Alice stays on Dart 0.7.4 (the mixed-fleet period). Messages already
// in flight still decrypt, and the session keeps going both ways on X3DH v3.
// The frozen-fixture version of this check is rust/tests/dart_state_compat.rs.

import 'dart:convert';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:arx_signal_rust/testing.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' as dart;
import 'package:test/test.dart';

Uint8List _utf8(String s) => Uint8List.fromList(utf8.encode(s));

void main() {
  setUpAll(initArxSignalRust);

  test('Dart records move into Rust; the Dart peer never notices', () async {
    final aliceAddr = dart.SignalProtocolAddress('alice', 1);
    final bobAddr = dart.SignalProtocolAddress('bob', 1);
    final aliceId = dart.generateIdentityKeyPair();
    final bobId = dart.generateIdentityKeyPair();
    final bobReg = dart.generateRegistrationId(false);
    final alice = dart.InMemorySignalProtocolStore(aliceId, dart.generateRegistrationId(false));
    final bob = dart.InMemorySignalProtocolStore(bobId, bobReg);

    final preKeys = dart.generatePreKeys(1, 5);
    for (final pk in preKeys) {
      await bob.storePreKey(pk.id, pk);
    }
    final signed = dart.generateSignedPreKey(bobId, 1);
    await bob.storeSignedPreKey(1, signed);
    await dart.SessionBuilder.fromSignalStore(alice, bobAddr).processPreKeyBundle(
      dart.PreKeyBundle(
        bobReg,
        1,
        1,
        preKeys.first.getKeyPair().publicKey,
        1,
        signed.getKeyPair().publicKey,
        signed.signature,
        bobId.getPublicKey(),
      ),
    );
    final aliceCipher = dart.SessionCipher.fromStore(alice, bobAddr);
    final bobCipher = dart.SessionCipher.fromStore(bob, aliceAddr);

    // History on Dart, both directions.
    final first = await aliceCipher.encrypt(_utf8('hi'));
    await bobCipher.decrypt(dart.PreKeySignalMessage(first.serialize()));
    for (var i = 0; i < 3; i++) {
      final b = await bobCipher.encrypt(_utf8('b$i'));
      await aliceCipher.decryptFromSignal(dart.SignalMessage.fromSerialized(b.serialize()));
      final a = await aliceCipher.encrypt(_utf8('a$i'));
      await bobCipher.decryptFromSignal(dart.SignalMessage.fromSerialized(a.serialize()));
    }

    // Alice sends two messages Bob has not received when he updates.
    final pending1 = await aliceCipher.encrypt(_utf8('pending 1'));
    final pending2 = await aliceCipher.encrypt(_utf8('pending 2'));

    // Bob updates: his CypherKey rows load into the Rust engine unchanged.
    final rustBob = RustDevice.fromRecords(
      address: SignalAddress(name: 'bob', deviceId: 1),
      identityKeyPair: bobId.serialize(),
      publicKey: bobId.getPublicKey().serialize(),
      registrationId: bobReg,
      sessions: {SignalAddress(name: 'alice', deviceId: 1): (await bob.loadSession(aliceAddr)).serialize()},
      identities: {SignalAddress(name: 'alice', deviceId: 1): (await bob.getIdentity(aliceAddr))!.serialize()},
      preKeys: {for (final pk in preKeys.skip(1)) pk.id: pk.serialize()},
      signedPreKeys: {1: signed.serialize()},
    );
    final aliceRust = SignalAddress(name: 'alice', deviceId: 1);

    expect(await rustBob.receive(aliceRust, SignalMessageKind.whisper, pending2.serialize()), 'pending 2');
    expect(await rustBob.receive(aliceRust, SignalMessageKind.whisper, pending1.serialize()), 'pending 1');

    for (var i = 0; i < 4; i++) {
      final out = await rustBob.send(aliceRust, 'rust $i');
      expect(out.kind, SignalMessageKind.whisper);
      expect(out.messageVersion, 3);
      final plain = await aliceCipher.decryptFromSignal(dart.SignalMessage.fromSerialized(Uint8List.fromList(out.ciphertext)));
      expect(utf8.decode(plain), 'rust $i');

      final a = await aliceCipher.encrypt(_utf8('dart $i'));
      expect(await rustBob.receive(aliceRust, SignalMessageKind.whisper, a.serialize()), 'dart $i');
    }

    final info = sessionInfo(record: rustBob.sessions.values.single);
    expect(info.sessionVersion, 3);
    expect(info.hasPqRatchetState, isFalse);
  });
}
