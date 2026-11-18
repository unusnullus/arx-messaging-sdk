import 'dart:convert';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:arx_signal_rust/testing.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' as dart;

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
  Scenario('Dart 0.7.4 → Rust: X3DH', _dartToRust),
  Scenario('Rust → Dart 0.7.4: X3DH', _rustToDart),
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

class _DartDevice {
  _DartDevice(String name)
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

Future<String> _dartToRust() async {
  final dartAlice = _DartDevice('dart-alice');
  final rustBob = await RustDevice.create('rust-bob');
  final b = rustBob.bundle();
  await dart.SessionBuilder.fromSignalStore(dartAlice.store, dart.SignalProtocolAddress('rust-bob', 1)).processPreKeyBundle(
    dart.PreKeyBundle(
      b.registrationId,
      b.deviceId,
      b.preKeyId,
      dart.Curve.decodePoint(b.preKeyPublic!, 0),
      b.signedPreKeyId,
      dart.Curve.decodePoint(b.signedPreKeyPublic, 0),
      b.signedPreKeySignature,
      dart.IdentityKey.fromBytes(b.identityKey, 0),
    ),
  );
  final cipher = dartAlice.cipherFor(rustBob.address);
  final first = await cipher.encrypt(utf8.encode('from dart'));
  check(
    await rustBob.receive(dartAlice.rustAddress, SignalMessageKind.preKey, first.serialize()) == 'from dart',
    'rust decrypts dart PreKey message',
  );
  final reply = await rustBob.send(dartAlice.rustAddress, 'from rust');
  check(reply.messageVersion == 3, 'reply v${reply.messageVersion}');
  final plain = await cipher.decryptFromSignal(dart.SignalMessage.fromSerialized(Uint8List.fromList(reply.ciphertext)));
  check(utf8.decode(plain) == 'from rust', 'dart decrypts rust reply');
  return 'v3 both ways';
}

Future<String> _rustToDart() async {
  final rustAlice = await RustDevice.create('rust-alice');
  final dartBob = _DartDevice('dart-bob');
  await rustAlice.startSession(dartBob.rustAddress, await dartBob.publishBundle());
  final first = await rustAlice.send(dartBob.rustAddress, 'hi dart');
  check(first.messageVersion == 3, 'first message v${first.messageVersion}');
  final cipher = dartBob.cipherFor(rustAlice.address);
  final plain = await cipher.decrypt(dart.PreKeySignalMessage(Uint8List.fromList(first.ciphertext)));
  check(utf8.decode(plain) == 'hi dart', 'dart decrypts rust PreKey message');
  final d = await cipher.encrypt(utf8.encode('back'));
  check(await rustAlice.receive(dartBob.rustAddress, SignalMessageKind.whisper, d.serialize()) == 'back', 'rust decrypts dart reply');
  return 'v3 both ways';
}
