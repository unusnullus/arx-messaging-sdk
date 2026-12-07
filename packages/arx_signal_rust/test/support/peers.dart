// AM-1809 Phase 0 spike 5 — one device interface for the interop scenarios.
//
// [RustPeer]: arx_signal_rust (libsignal v0.74.1). Native through FRB on the
// Dart VM, WASM through the wasm-bindgen layer in a browser — the same test
// file covers both, depending on the platform it runs on. (The Dart 0.7.4
// peer these scenarios once also ran against is gone with the old library;
// its output lives on as frozen vectors, see test/fixtures/.)

import 'dart:convert';
import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart';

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
  String get label => 'rust:${address.name}.${address.deviceId}';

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

/// Version both ends must agree on: 4 when the responder's bundle carried a
/// Kyber key, else 3.
int expectedVersion(RustPeer initiator, RustPeer responder) => responder.kyber ? 4 : 3;
