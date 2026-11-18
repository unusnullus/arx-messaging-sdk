// AM-1809 Phase 0 spike 1 — the libsignal v0.74.1 bridge, called from Dart.
//
// Rust ↔ Rust must negotiate PQXDH + SPQR (version 4); Rust ↔ Dart 0.7.4 must
// fall back to X3DH (version 3) in both directions, because the Dart fleet
// stays on the wire during the mixed-fleet period.

import 'dart:convert';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' as dart;
import 'package:test/test.dart';

import 'package:arx_signal_rust/testing.dart';

/// A Dart 0.7.4 device: today's production client.
class DartDevice {
  DartDevice(String name)
    : address = dart.SignalProtocolAddress(name, 1),
      identity = dart.generateIdentityKeyPair(),
      registrationId = dart.generateRegistrationId(false) {
    store = dart.InMemorySignalProtocolStore(identity, registrationId);
  }

  final dart.SignalProtocolAddress address;
  final dart.IdentityKeyPair identity;
  final int registrationId;
  late final dart.InMemorySignalProtocolStore store;

  SignalAddress get rustAddress => SignalAddress(name: address.getName(), deviceId: address.getDeviceId());

  /// Publishes a bundle the way the Dart client does today: no Kyber key.
  Future<PreKeyBundleInput> publishBundle() async {
    final preKey = dart.generatePreKeys(1, 1).single;
    final signed = dart.generateSignedPreKey(identity, 1);
    await store.storePreKey(preKey.id, preKey);
    await store.storeSignedPreKey(signed.id, signed);
    return PreKeyBundleInput(
      registrationId: registrationId,
      deviceId: address.getDeviceId(),
      preKeyId: preKey.id,
      preKeyPublic: preKey.getKeyPair().publicKey.serialize(),
      signedPreKeyId: signed.id,
      signedPreKeyPublic: signed.getKeyPair().publicKey.serialize(),
      signedPreKeySignature: signed.signature,
      identityKey: identity.getPublicKey().serialize(),
    );
  }

  dart.SessionCipher cipherFor(SignalAddress peer) =>
      dart.SessionCipher.fromStore(store, dart.SignalProtocolAddress(peer.name, peer.deviceId));
}

dart.PreKeyBundle toDartBundle(PreKeyBundleInput b) => dart.PreKeyBundle(
  b.registrationId,
  b.deviceId,
  b.preKeyId,
  dart.Curve.decodePoint(b.preKeyPublic!, 0),
  b.signedPreKeyId,
  dart.Curve.decodePoint(b.signedPreKeyPublic, 0),
  b.signedPreKeySignature,
  dart.IdentityKey.fromBytes(b.identityKey, 0),
);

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

  test('Dart 0.7.4 → Rust: X3DH PreKey message is accepted', () async {
    final dartAlice = DartDevice('dart-alice');
    final rustBob = await RustDevice.create('rust-bob');

    // Dart only understands the classical part of Bob's bundle.
    await dart.SessionBuilder.fromSignalStore(
      dartAlice.store,
      dart.SignalProtocolAddress('rust-bob', 1),
    ).processPreKeyBundle(toDartBundle(rustBob.bundle()));
    final cipher = dartAlice.cipherFor(rustBob.address);

    final first = await cipher.encrypt(utf8.encode('from dart'));
    expect(first.getType(), dart.CiphertextMessage.prekeyType);
    expect(await rustBob.receive(dartAlice.rustAddress, SignalMessageKind.preKey, first.serialize()), 'from dart');
    expect((await rustBob.sessionWith(dartAlice.rustAddress)).sessionVersion, 3);

    final reply = await rustBob.send(dartAlice.rustAddress, 'from rust');
    expect(reply.messageVersion, 3);
    final plain = await cipher.decryptFromSignal(dart.SignalMessage.fromSerialized(Uint8List.fromList(reply.ciphertext)));
    expect(utf8.decode(plain), 'from rust');

    final next = await cipher.encrypt(utf8.encode('again'));
    expect(await rustBob.receive(dartAlice.rustAddress, SignalMessageKind.whisper, next.serialize()), 'again');
  });

  test('Rust → Dart 0.7.4: bundle without Kyber gives X3DH', () async {
    final rustAlice = await RustDevice.create('rust-alice');
    final dartBob = DartDevice('dart-bob');

    await rustAlice.startSession(dartBob.rustAddress, await dartBob.publishBundle());
    final first = await rustAlice.send(dartBob.rustAddress, 'hi dart');
    expect(first.kind, SignalMessageKind.preKey);
    expect(first.messageVersion, 3);

    final cipher = dartBob.cipherFor(rustAlice.address);
    final plain = await cipher.decrypt(dart.PreKeySignalMessage(Uint8List.fromList(first.ciphertext)));
    expect(utf8.decode(plain), 'hi dart');

    for (var i = 0; i < 5; i++) {
      final d = await cipher.encrypt(utf8.encode('d$i'));
      expect(await rustAlice.receive(dartBob.rustAddress, SignalMessageKind.whisper, d.serialize()), 'd$i');
      final r = await rustAlice.send(dartBob.rustAddress, 'r$i');
      final p = await cipher.decryptFromSignal(dart.SignalMessage.fromSerialized(Uint8List.fromList(r.ciphertext)));
      expect(utf8.decode(p), 'r$i');
    }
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
