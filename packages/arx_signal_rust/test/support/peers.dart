// AM-1809 Phase 0 spike 5 — one device interface over both engines, so every
// interop scenario runs for every pairing:
//
// - [DartPeer]: libsignal_protocol_dart 0.7.4, today's production client.
// - [RustPeer]: arx_signal_rust (libsignal v0.74.1). Native through FRB on the
//   Dart VM, WASM through the wasm-bindgen layer in a browser — the same test
//   file covers both, depending on the platform it runs on.
//
// Sender Keys stay on libsignal_protocol_dart in Phase 1 for every engine
// (Groups decision in the plan), so each peer also carries a Dart
// sender-key store; only the SKDM's 1:1 transport differs by engine.

import 'dart:convert';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart';
import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' as dart;

enum Engine { dart, rust }

/// A 1:1 message on the wire.
class Envelope {
  Envelope(this.kind, this.ciphertext, this.version);

  final SignalMessageKind kind;
  final Uint8List ciphertext;

  /// 3 = X3DH / classical, 4 = PQXDH + SPQR.
  final int version;

  Map<String, Object> toJson() => {'kind': kind.name, 'ciphertext': base64.encode(ciphertext), 'version': version};

  static Envelope fromJson(Map<String, dynamic> j) =>
      Envelope(SignalMessageKind.values.byName(j['kind'] as String), base64.decode(j['ciphertext'] as String), j['version'] as int);
}

abstract class Peer {
  Peer(this.address);

  final SignalAddress address;
  Engine get engine;

  /// Sender keys: Dart 0.7.4 on every engine through Phase 1.
  final senderKeys = dart.InMemorySenderKeyStore();

  String get label => '${engine.name}:${address.name}.${address.deviceId}';

  /// A fresh bundle, as the backend would serve it (one one-time prekey used
  /// per fetch).
  Future<PreKeyBundleInput> nextBundle();

  Future<void> startSession(SignalAddress remote, PreKeyBundleInput bundle);

  Future<Envelope> send(SignalAddress to, List<int> plaintext);

  Future<Uint8List> receive(SignalAddress from, Envelope message);

  /// Version of the session with [peer] (3 or 4).
  Future<int> sessionVersion(SignalAddress peer);

  Future<String> receiveText(SignalAddress from, Envelope m) async => utf8.decode(await receive(from, m));

  Future<Envelope> sendText(SignalAddress to, String text) => send(to, utf8.encode(text));
}

// ------------------------------------------------------------ Dart 0.7.4

class DartPeer extends Peer {
  DartPeer(String name, {int deviceId = 1})
    : identity = dart.generateIdentityKeyPair(),
      registrationId = dart.generateRegistrationId(false),
      super(SignalAddress(name: name, deviceId: deviceId)) {
    store = dart.InMemorySignalProtocolStore(identity, registrationId);
  }

  final dart.IdentityKeyPair identity;
  final int registrationId;
  late final dart.InMemorySignalProtocolStore store;
  int _nextPreKeyId = 1;
  dart.SignedPreKeyRecord? _signed;

  @override
  Engine get engine => Engine.dart;

  static dart.SignalProtocolAddress _a(SignalAddress a) => dart.SignalProtocolAddress(a.name, a.deviceId);

  @override
  Future<PreKeyBundleInput> nextBundle() async {
    final preKey = dart.generatePreKeys(_nextPreKeyId++, 1).single;
    await store.storePreKey(preKey.id, preKey);
    if (_signed == null) {
      _signed = dart.generateSignedPreKey(identity, 1);
      await store.storeSignedPreKey(1, _signed!);
    }
    return PreKeyBundleInput(
      registrationId: registrationId,
      deviceId: address.deviceId,
      preKeyId: preKey.id,
      preKeyPublic: preKey.getKeyPair().publicKey.serialize(),
      signedPreKeyId: _signed!.id,
      signedPreKeyPublic: _signed!.getKeyPair().publicKey.serialize(),
      signedPreKeySignature: _signed!.signature,
      identityKey: identity.getPublicKey().serialize(),
    );
  }

  @override
  Future<void> startSession(SignalAddress remote, PreKeyBundleInput b) =>
      // Dart 0.7.4 sees only the classical part of a Rust bundle.
      dart.SessionBuilder.fromSignalStore(store, _a(remote)).processPreKeyBundle(
        dart.PreKeyBundle(
          b.registrationId,
          b.deviceId,
          b.preKeyId,
          b.preKeyPublic == null ? null : dart.Curve.decodePoint(b.preKeyPublic!, 0),
          b.signedPreKeyId,
          dart.Curve.decodePoint(b.signedPreKeyPublic, 0),
          // A copy: Dart 0.7.4 verify clears bit 7 of byte 63 in place.
          Uint8List.fromList(b.signedPreKeySignature),
          dart.IdentityKey.fromBytes(b.identityKey, 0),
        ),
      );

  dart.SessionCipher _cipher(SignalAddress peer) => dart.SessionCipher.fromStore(store, _a(peer));

  @override
  Future<Envelope> send(SignalAddress to, List<int> plaintext) async {
    final m = await _cipher(to).encrypt(Uint8List.fromList(plaintext));
    return Envelope(
      m.getType() == dart.CiphertextMessage.prekeyType ? SignalMessageKind.preKey : SignalMessageKind.whisper,
      m.serialize(),
      3,
    );
  }

  @override
  Future<Uint8List> receive(SignalAddress from, Envelope m) {
    final cipher = _cipher(from);
    return switch (m.kind) {
      SignalMessageKind.preKey => cipher.decrypt(dart.PreKeySignalMessage(m.ciphertext)),
      SignalMessageKind.whisper => cipher.decryptFromSignal(dart.SignalMessage.fromSerialized(m.ciphertext)),
    };
  }

  @override
  Future<int> sessionVersion(SignalAddress peer) async => (await store.loadSession(_a(peer))).sessionState.getSessionVersion();
}

// ------------------------------------------------------------ Rust v0.74.1

/// A Rust device whose "database" is a set of maps, in the shape of the
/// CypherKey table. Serializable, so a conversation written by one runtime
/// (native) can be continued by another (WASM) — see interop_matrix_test.
class RustPeer extends Peer {
  RustPeer._(super.address, this.identity, this.registrationId);

  final GeneratedIdentity identity;
  final int registrationId;

  final Map<String, Uint8List> sessions = {};
  final Map<String, Uint8List> identities = {};
  final Map<int, Uint8List> preKeys = {};
  final Map<int, Uint8List> signedPreKeys = {};
  final Map<int, Uint8List> kyberPreKeys = {};

  /// Public halves still to hand out, one per bundle fetch.
  final List<GeneratedKey> _freePreKeys = [];
  final List<GeneratedKey> _freeKyberPreKeys = [];
  late GeneratedKey _signed;
  late GeneratedKey _lastResort;

  /// Whether bundles carry a Kyber key (false = a Rust device whose bundle the
  /// backend served without one, e.g. before Phase 1 backend ships).
  bool kyber = true;

  @override
  Engine get engine => Engine.rust;

  static Future<RustPeer> create(String name, {int deviceId = 1}) async {
    final identity = generateIdentityKeyPair();
    final peer = RustPeer._(SignalAddress(name: name, deviceId: deviceId), identity, generateRegistrationId());
    final pre = generatePreKeys(startId: 1, count: 8);
    for (final k in pre) {
      peer.preKeys[k.id] = k.record;
    }
    peer._freePreKeys.addAll(pre);
    peer._signed = generateSignedPreKey(identityKeyPair: identity.keyPair, id: 1);
    peer.signedPreKeys[1] = peer._signed.record;
    final kyber = generateKyberPreKeys(identityKeyPair: identity.keyPair, startId: 1, count: 4);
    for (final k in kyber) {
      peer.kyberPreKeys[k.id] = k.record;
    }
    peer._freeKyberPreKeys.addAll(kyber);
    peer._lastResort = (generateKyberPreKeys(identityKeyPair: identity.keyPair, startId: lastResortKyberId, count: 1)).single;
    peer.kyberPreKeys[lastResortKyberId] = peer._lastResort.record;
    return peer;
  }

  static const lastResortKyberId = 0xFFFFFF;

  @override
  Future<PreKeyBundleInput> nextBundle() async {
    final pre = _freePreKeys.isEmpty ? null : _freePreKeys.removeAt(0);
    // One-time Kyber keys first, then the last-resort key (never deleted).
    final kyberKey = !kyber
        ? null
        : _freeKyberPreKeys.isEmpty
        ? _lastResort
        : _freeKyberPreKeys.removeAt(0);
    return PreKeyBundleInput(
      registrationId: registrationId,
      deviceId: address.deviceId,
      preKeyId: pre?.id,
      preKeyPublic: pre?.publicKey,
      signedPreKeyId: _signed.id,
      signedPreKeyPublic: _signed.publicKey,
      signedPreKeySignature: _signed.signature,
      identityKey: identity.publicKey,
      kyberPreKeyId: kyberKey?.id,
      kyberPreKeyPublic: kyberKey?.publicKey,
      kyberPreKeySignature: kyberKey?.signature,
    );
  }

  static String _key(SignalAddress a) => '${a.name}::${a.deviceId}';

  static SignalAddress _address(String key) {
    final i = key.lastIndexOf('::');
    return SignalAddress(name: key.substring(0, i), deviceId: int.parse(key.substring(i + 2)));
  }

  StoreSnapshot snapshot() => StoreSnapshot(
    identityKeyPair: identity.keyPair,
    registrationId: registrationId,
    sessions: [for (final e in sessions.entries) AddressedRecord(address: _address(e.key), record: e.value)],
    identities: [for (final e in identities.entries) AddressedRecord(address: _address(e.key), record: e.value)],
    preKeys: [for (final e in preKeys.entries) IdRecord(id: e.key, record: e.value)],
    signedPreKeys: [for (final e in signedPreKeys.entries) IdRecord(id: e.key, record: e.value)],
    kyberPreKeys: [for (final e in kyberPreKeys.entries) IdRecord(id: e.key, record: e.value)],
  );

  void commit(StoreChanges c) {
    for (final r in c.sessions) {
      sessions[_key(r.address)] = r.record;
    }
    for (final r in c.identities) {
      identities[_key(r.address)] = r.record;
    }
    for (final id in c.removedPreKeyIds) {
      preKeys.remove(id);
    }
    for (final id in c.usedKyberPreKeyIds) {
      if (id != lastResortKyberId) kyberPreKeys.remove(id);
    }
  }

  /// FRB's SignalBridgeError has no toString; failures should say what broke.
  Future<T> _r<T>(String op, SignalAddress peer, Future<T> Function() f) async {
    try {
      return await f();
    } on SignalBridgeError catch (e) {
      throw StateError('$label $op ${peer.name}.${peer.deviceId}: ${e.kind.name}: ${e.message}');
    }
  }

  @override
  Future<void> startSession(SignalAddress remote, PreKeyBundleInput b) =>
      _r('startSession', remote, () async => commit(processPreKeyBundle(store: snapshot(), remote: remote, bundle: b)));

  @override
  Future<Envelope> send(SignalAddress to, List<int> plaintext) async {
    final out = await _r('send', to, () async => encrypt(store: snapshot(), remote: to, plaintext: plaintext));
    commit(out.changes);
    return Envelope(out.kind, out.ciphertext, out.messageVersion);
  }

  @override
  Future<Uint8List> receive(SignalAddress from, Envelope m) async {
    final out = await _r('receive', from, () async => decrypt(store: snapshot(), remote: from, kind: m.kind, ciphertext: m.ciphertext));
    commit(out.changes);
    return out.plaintext;
  }

  @override
  Future<int> sessionVersion(SignalAddress peer) async => sessionInfo(record: sessions[_key(peer)]!).sessionVersion;

  Future<SessionInfo> session(SignalAddress peer) async => sessionInfo(record: sessions[_key(peer)]!);

  // ---------------------------------------------------------- persistence

  Map<String, Object> toJson() {
    Map<String, String> b64<K>(Map<K, Uint8List> m) => {for (final e in m.entries) '${e.key}': base64.encode(e.value)};
    return {
      'name': address.name,
      'deviceId': address.deviceId,
      'identityKeyPair': base64.encode(identity.keyPair),
      'identityPublic': base64.encode(identity.publicKey),
      'registrationId': registrationId,
      'sessions': b64(sessions),
      'identities': b64(identities),
      'preKeys': b64(preKeys),
      'signedPreKeys': b64(signedPreKeys),
      'kyberPreKeys': b64(kyberPreKeys),
    };
  }

  /// Loads a device another runtime wrote. It can receive and send on its
  /// existing sessions; it hands out no new bundles.
  static RustPeer fromJson(Map<String, dynamic> j) {
    final peer = RustPeer._(
      SignalAddress(name: j['name'] as String, deviceId: j['deviceId'] as int),
      GeneratedIdentity(keyPair: base64.decode(j['identityKeyPair'] as String), publicKey: base64.decode(j['identityPublic'] as String)),
      j['registrationId'] as int,
    );
    void load<K>(String key, Map<K, Uint8List> into, K Function(String) k) {
      for (final e in (j[key] as Map<String, dynamic>).entries) {
        into[k(e.key)] = base64.decode(e.value as String);
      }
    }

    load('sessions', peer.sessions, (k) => k);
    load('identities', peer.identities, (k) => k);
    load('preKeys', peer.preKeys, int.parse);
    load('signedPreKeys', peer.signedPreKeys, int.parse);
    load('kyberPreKeys', peer.kyberPreKeys, int.parse);
    return peer;
  }
}

Future<Peer> makePeer(Engine engine, String name, {int deviceId = 1}) => switch (engine) {
  Engine.dart => Future.value(DartPeer(name, deviceId: deviceId)),
  Engine.rust => RustPeer.create(name, deviceId: deviceId),
};

/// Version both ends must agree on: 4 only when both are Rust and the
/// responder's bundle carried a Kyber key.
int expectedVersion(Peer initiator, Peer responder) => initiator is RustPeer && responder is RustPeer && responder.kyber ? 4 : 3;
