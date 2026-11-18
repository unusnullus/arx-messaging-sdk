import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;

import '../store/signal_protocol_store.dart';

/// A [SignalProtocolStore] that proxies reads to an underlying real store and
/// absorbs every write into an in-memory overlay.
///
/// Discarding the instance discards all buffered writes; the underlying store
/// is unchanged.
class BufferingProtocolStore extends SignalProtocolStore {
  final SignalProtocolStore _underlying;

  final Map<SignalProtocolAddress, SessionRecord> _sessionOverlay = <SignalProtocolAddress, SessionRecord>{};

  /// AM-1809 — sessions the Rust engine wrote, kept as the exact bytes. An
  /// address is in at most one of the two session overlays.
  final Map<SignalProtocolAddress, Uint8List> _sessionBytesOverlay = <SignalProtocolAddress, Uint8List>{};

  final Map<int, ({Uint8List record, bool lastResort})> _kyberOverlay = <int, ({Uint8List record, bool lastResort})>{};
  final Set<int> _kyberUsed = <int>{};
  final Set<SignalProtocolAddress> _sessionDeleted = <SignalProtocolAddress>{};
  final Set<String> _sessionsDeletedByName = <String>{};

  final Map<SignalProtocolAddress, IdentityKey?> _identityOverlay = <SignalProtocolAddress, IdentityKey?>{};
  final Set<SignalProtocolAddress> _identityRemoved = <SignalProtocolAddress>{};
  IdentityKeyPair? _localIdentityKeyPairOverlay;

  final Map<int, PreKeyRecord?> _preKeyOverlay = <int, PreKeyRecord?>{};
  final Set<int> _preKeyDeleted = <int>{};

  final Map<int, SignedPreKeyRecord?> _signedPreKeyOverlay = <int, SignedPreKeyRecord?>{};
  final Set<int> _signedPreKeyDeleted = <int>{};

  BufferingProtocolStore(this._underlying);

  @override
  Future<IdentityKeyPair> getIdentityKeyPair() async {
    if (_localIdentityKeyPairOverlay != null) {
      return _localIdentityKeyPairOverlay!;
    }
    return _underlying.getIdentityKeyPair();
  }

  @override
  Future<int> getLocalRegistrationId() => _underlying.getLocalRegistrationId();

  @override
  Future<bool> saveIdentity(SignalProtocolAddress address, IdentityKey? identityKey) async {
    _identityRemoved.remove(address);
    _identityOverlay[address] = identityKey;
    return true;
  }

  @override
  Future<bool> isTrustedIdentity(SignalProtocolAddress address, IdentityKey? identityKey, Direction direction) {
    if (_identityOverlay.containsKey(address)) {
      final IdentityKey? stored = _identityOverlay[address];
      if (stored == null) {
        return Future<bool>.value(true);
      }
      return Future<bool>.value(stored == identityKey);
    }
    if (_identityRemoved.contains(address)) {
      return Future<bool>.value(true);
    }
    return _underlying.isTrustedIdentity(address, identityKey, direction);
  }

  @override
  Future<IdentityKey?> getIdentity(SignalProtocolAddress address) async {
    if (_identityOverlay.containsKey(address)) {
      return _identityOverlay[address];
    }
    if (_identityRemoved.contains(address)) {
      return null;
    }
    return _underlying.getIdentity(address);
  }

  @override
  Future<void> removeIdentity(SignalProtocolAddress address) async {
    _identityOverlay.remove(address);
    _identityRemoved.add(address);
  }

  @override
  Future<void> setLocalIdentityKeyPair(IdentityKeyPair identityKeyPair) async {
    _localIdentityKeyPairOverlay = identityKeyPair;
  }

  @override
  Future<PreKeyRecord> loadPreKey(int preKeyId) async {
    if (_preKeyOverlay.containsKey(preKeyId)) {
      final PreKeyRecord? record = _preKeyOverlay[preKeyId];
      if (record == null) {
        throw InvalidKeyIdException('PreKey $preKeyId not found in overlay');
      }
      return record;
    }
    if (_preKeyDeleted.contains(preKeyId)) {
      throw InvalidKeyIdException('PreKey $preKeyId deleted in overlay');
    }
    return _underlying.loadPreKey(preKeyId);
  }

  @override
  Future<void> storePreKey(int preKeyId, PreKeyRecord record) async {
    _preKeyDeleted.remove(preKeyId);
    _preKeyOverlay[preKeyId] = record;
  }

  @override
  Future<bool> containsPreKey(int preKeyId) async {
    if (_preKeyOverlay.containsKey(preKeyId)) {
      return _preKeyOverlay[preKeyId] != null;
    }
    if (_preKeyDeleted.contains(preKeyId)) {
      return false;
    }
    return _underlying.containsPreKey(preKeyId);
  }

  @override
  Future<void> removePreKey(int preKeyId) async {
    _preKeyOverlay[preKeyId] = null;
    _preKeyDeleted.add(preKeyId);
  }

  @override
  Future<int?> getLastPreKeyId() => _underlying.getLastPreKeyId();

  @override
  // Delegates to underlying (committed keys) like getLastPreKeyId — a coarse
  // watermark for PRD-235 IT-7 replenishment; the small unflushed overlay delta
  // does not matter for a "top up when low" decision.
  Future<int> countPreKeys() => _underlying.countPreKeys();

  @override
  Future<SignedPreKeyRecord> loadSignedPreKey(int signedPreKeyId) async {
    if (_signedPreKeyOverlay.containsKey(signedPreKeyId)) {
      final SignedPreKeyRecord? record = _signedPreKeyOverlay[signedPreKeyId];
      if (record == null) {
        throw InvalidKeyIdException('SignedPreKey $signedPreKeyId not found in overlay');
      }
      return record;
    }
    if (_signedPreKeyDeleted.contains(signedPreKeyId)) {
      throw InvalidKeyIdException('SignedPreKey $signedPreKeyId deleted in overlay');
    }
    return _underlying.loadSignedPreKey(signedPreKeyId);
  }

  @override
  Future<List<SignedPreKeyRecord>> loadSignedPreKeys() async {
    final List<SignedPreKeyRecord> underlying = await _underlying.loadSignedPreKeys();
    if (_signedPreKeyOverlay.isEmpty && _signedPreKeyDeleted.isEmpty) {
      return underlying;
    }
    final Map<int, SignedPreKeyRecord> merged = <int, SignedPreKeyRecord>{
      for (final SignedPreKeyRecord record in underlying) record.id: record,
    };
    for (final MapEntry<int, SignedPreKeyRecord?> entry in _signedPreKeyOverlay.entries) {
      if (entry.value == null) {
        merged.remove(entry.key);
      } else {
        merged[entry.key] = entry.value!;
      }
    }
    for (final int deletedId in _signedPreKeyDeleted) {
      merged.remove(deletedId);
    }
    return merged.values.toList();
  }

  @override
  Future<void> storeSignedPreKey(int signedPreKeyId, SignedPreKeyRecord record) async {
    _signedPreKeyDeleted.remove(signedPreKeyId);
    _signedPreKeyOverlay[signedPreKeyId] = record;
  }

  @override
  Future<bool> containsSignedPreKey(int signedPreKeyId) async {
    if (_signedPreKeyOverlay.containsKey(signedPreKeyId)) {
      return _signedPreKeyOverlay[signedPreKeyId] != null;
    }
    if (_signedPreKeyDeleted.contains(signedPreKeyId)) {
      return false;
    }
    return _underlying.containsSignedPreKey(signedPreKeyId);
  }

  @override
  Future<void> removeSignedPreKey(int signedPreKeyId) async {
    _signedPreKeyOverlay[signedPreKeyId] = null;
    _signedPreKeyDeleted.add(signedPreKeyId);
  }

  @override
  Future<SessionRecord> loadSession(SignalProtocolAddress address) async {
    if (_sessionsDeletedByName.contains(address.getName())) {
      return SessionRecord();
    }
    if (_sessionOverlay.containsKey(address)) {
      return _sessionOverlay[address]!;
    }
    final Uint8List? bytes = _sessionBytesOverlay[address];
    if (bytes != null) {
      return SessionRecord.fromSerialized(bytes);
    }
    if (_sessionDeleted.contains(address)) {
      return SessionRecord();
    }
    return _underlying.loadSession(address);
  }

  @override
  Future<List<int>> getSubDeviceSessions(String name) async {
    if (_sessionsDeletedByName.contains(name)) {
      return <int>[];
    }
    final Set<int> deviceIds = <int>{
      for (final SignalProtocolAddress address in <SignalProtocolAddress>[..._sessionOverlay.keys, ..._sessionBytesOverlay.keys])
        if (address.getName() == name && !_sessionDeleted.contains(address)) address.getDeviceId(),
    };
    if (deviceIds.isNotEmpty) {
      return deviceIds.toList();
    }
    return _underlying.getSubDeviceSessions(name);
  }

  @override
  Future<void> storeSession(SignalProtocolAddress address, SessionRecord record) async {
    _sessionsDeletedByName.remove(address.getName());
    _sessionDeleted.remove(address);
    _sessionBytesOverlay.remove(address);
    _sessionOverlay[address] = record;
  }

  @override
  Future<bool> containsSession(SignalProtocolAddress address) async {
    if (_sessionsDeletedByName.contains(address.getName())) {
      return false;
    }
    if (_sessionOverlay.containsKey(address) || _sessionBytesOverlay.containsKey(address)) {
      return true;
    }
    if (_sessionDeleted.contains(address)) {
      return false;
    }
    return _underlying.containsSession(address);
  }

  @override
  Future<void> deleteSession(SignalProtocolAddress address) async {
    _sessionOverlay.remove(address);
    _sessionBytesOverlay.remove(address);
    _sessionDeleted.add(address);
  }

  @override
  Future<void> deleteAllSessions(String name) async {
    _sessionsDeletedByName.add(name);
    _sessionOverlay.removeWhere((SignalProtocolAddress address, SessionRecord record) => address.getName() == name);
    _sessionBytesOverlay.removeWhere((SignalProtocolAddress address, Uint8List record) => address.getName() == name);
    _sessionDeleted.removeWhere((SignalProtocolAddress address) => address.getName() == name);
  }

  // --- AM-1809: raw session records ---

  @override
  Future<Uint8List?> loadSessionBytes(SignalProtocolAddress address) async {
    if (_sessionsDeletedByName.contains(address.getName())) {
      return null;
    }
    final Uint8List? bytes = _sessionBytesOverlay[address];
    if (bytes != null) {
      return bytes;
    }
    final SessionRecord? typed = _sessionOverlay[address];
    if (typed != null) {
      return typed.serialize();
    }
    if (_sessionDeleted.contains(address)) {
      return null;
    }
    return _underlying.loadSessionBytes(address);
  }

  @override
  Future<void> storeSessionBytes(SignalProtocolAddress address, Uint8List record) async {
    _sessionsDeletedByName.remove(address.getName());
    _sessionDeleted.remove(address);
    _sessionOverlay.remove(address);
    _sessionBytesOverlay[address] = record;
  }

  // --- AM-1809: Kyber prekeys ---
  //
  // A preview decrypt may consume a one-time Kyber key in the overlay; the
  // underlying store still holds it for the real decrypt.

  @override
  Future<Uint8List?> loadKyberPreKey(int kyberPreKeyId) async {
    final ({Uint8List record, bool lastResort})? buffered = _kyberOverlay[kyberPreKeyId];
    if (buffered != null) {
      return buffered.record;
    }
    if (_kyberUsed.contains(kyberPreKeyId) && !(await _underlying.kyberLastResortPreKeyIds()).contains(kyberPreKeyId)) {
      return null;
    }
    return _underlying.loadKyberPreKey(kyberPreKeyId);
  }

  @override
  Future<void> storeKyberPreKey(int kyberPreKeyId, Uint8List record, {required bool lastResort}) async {
    _kyberUsed.remove(kyberPreKeyId);
    _kyberOverlay[kyberPreKeyId] = (record: record, lastResort: lastResort);
  }

  @override
  Future<void> markKyberPreKeyUsed(int kyberPreKeyId) async {
    final ({Uint8List record, bool lastResort})? buffered = _kyberOverlay[kyberPreKeyId];
    if (buffered != null && !buffered.lastResort) {
      _kyberOverlay.remove(kyberPreKeyId);
    }
    _kyberUsed.add(kyberPreKeyId);
  }

  // Coarse watermarks from the committed keys, like [countPreKeys].
  @override
  Future<int> countKyberPreKeys() => _underlying.countKyberPreKeys();

  @override
  Future<int?> getLastKyberPreKeyId() => _underlying.getLastKyberPreKeyId();

  @override
  Future<List<int>> kyberLastResortPreKeyIds() async => <int>{
    ...await _underlying.kyberLastResortPreKeyIds(),
    for (final MapEntry<int, ({Uint8List record, bool lastResort})> entry in _kyberOverlay.entries)
      if (entry.value.lastResort) entry.key,
  }.toList()..sort();
}
