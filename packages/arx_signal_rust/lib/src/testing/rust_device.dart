import 'dart:convert';
import 'dart:typed_data';

import '../../arx_signal_rust.dart';

/// A Rust-backed device whose "database" is a set of maps — the same shape as
/// the CypherKey table: Dart loads a snapshot, Rust runs, Dart commits.
class RustDevice {
  RustDevice._(this.address, this.identity, this.registrationId);

  final SignalAddress address;
  final GeneratedIdentity identity;
  final int registrationId;

  final Map<String, Uint8List> sessions = {};
  final Map<String, Uint8List> identities = {};
  final Map<int, Uint8List> preKeys = {};
  final Map<int, Uint8List> signedPreKeys = {};
  final Map<int, Uint8List> kyberPreKeys = {};
  int? lastResortKyberId;

  late GeneratedKey publishedPreKey;
  late GeneratedKey publishedSignedPreKey;
  GeneratedKey? publishedKyberPreKey;

  static Future<RustDevice> create(String name, {bool withKyber = true}) async {
    final identity = generateIdentityKeyPair();
    final device = RustDevice._(SignalAddress(name: name, deviceId: 1), identity, generateRegistrationId());
    final pre = generatePreKeys(startId: 1, count: 100);
    for (final k in pre) {
      device.preKeys[k.id] = k.record;
    }
    device.publishedPreKey = pre.first;
    final signed = generateSignedPreKey(identityKeyPair: identity.keyPair, id: 1);
    device.signedPreKeys[signed.id] = signed.record;
    device.publishedSignedPreKey = signed;
    if (withKyber) {
      final oneTime = generateKyberPreKeys(identityKeyPair: identity.keyPair, startId: 1, count: 10);
      final lastResort = (generateKyberPreKeys(identityKeyPair: identity.keyPair, startId: 0xFFFFFF, count: 1)).single;
      for (final k in [...oneTime, lastResort]) {
        device.kyberPreKeys[k.id] = k.record;
      }
      device.lastResortKyberId = lastResort.id;
      device.publishedKyberPreKey = oneTime.first;
    }
    return device;
  }

  /// In-place migration: a device whose CypherKey rows were written by
  /// the Dart libsignal client 0.7.4, loaded as they are. [sessions] and
  /// [identities] are keyed by address; no Kyber keys exist yet.
  static RustDevice fromRecords({
    required SignalAddress address,
    required Uint8List identityKeyPair,
    required Uint8List publicKey,
    required int registrationId,
    Map<SignalAddress, Uint8List> sessions = const {},
    Map<SignalAddress, Uint8List> identities = const {},
    Map<int, Uint8List> preKeys = const {},
    Map<int, Uint8List> signedPreKeys = const {},
  }) {
    final device = RustDevice._(address, GeneratedIdentity(keyPair: identityKeyPair, publicKey: publicKey), registrationId);
    for (final e in sessions.entries) {
      device.sessions[_key(e.key)] = e.value;
    }
    for (final e in identities.entries) {
      device.identities[_key(e.key)] = e.value;
    }
    device.preKeys.addAll(preKeys);
    device.signedPreKeys.addAll(signedPreKeys);
    return device;
  }

  PreKeyBundleInput bundle() => PreKeyBundleInput(
    registrationId: registrationId,
    deviceId: address.deviceId,
    preKeyId: publishedPreKey.id,
    preKeyPublic: publishedPreKey.publicKey,
    signedPreKeyId: publishedSignedPreKey.id,
    signedPreKeyPublic: publishedSignedPreKey.publicKey,
    signedPreKeySignature: publishedSignedPreKey.signature,
    identityKey: identity.publicKey,
    kyberPreKeyId: publishedKyberPreKey?.id,
    kyberPreKeyPublic: publishedKyberPreKey?.publicKey,
    kyberPreKeySignature: publishedKyberPreKey?.signature,
  );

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

  Future<void> startSession(SignalAddress remote, PreKeyBundleInput b) async {
    commit(processPreKeyBundle(store: snapshot(), remote: remote, bundle: b));
  }

  Future<EncryptOutput> send(SignalAddress to, String text) async {
    final out = encrypt(store: snapshot(), remote: to, plaintext: utf8.encode(text));
    commit(out.changes);
    return out;
  }

  Future<String> receive(SignalAddress from, SignalMessageKind kind, List<int> ciphertext) async {
    final out = decrypt(store: snapshot(), remote: from, kind: kind, ciphertext: ciphertext);
    commit(out.changes);
    return utf8.decode(out.plaintext);
  }

  Future<SessionInfo> sessionWith(SignalAddress peer) async => sessionInfo(record: sessions[_key(peer)]!);
}
