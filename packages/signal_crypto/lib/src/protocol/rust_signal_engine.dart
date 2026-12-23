import 'dart:typed_data';

import 'package:arx_signal_rust/arx_signal_rust.dart' as rust;
import 'package:signal_crypto/signal_types.dart';

import '../facade/exceptions.dart';
import '../keys/signal_pre_key_bundle.dart';
import '../store/signal_protocol_store.dart';

/// What [RustSignalEngine.encrypt] produced.
class SignalCiphertext {
  final Uint8List bytes;

  /// True for a `PreKeySignalMessage` (the peer has not answered yet).
  final bool isPreKey;

  /// 3 = X3DH / classical ratchet, 4 = PQXDH + SPQR.
  final int messageVersion;

  const SignalCiphertext({required this.bytes, required this.isPreKey, required this.messageVersion});
}

/// What an incoming 1:1 payload is, read from its bytes alone.
class SignalCiphertextInfo {
  final bool isPreKey;

  /// 3 = X3DH / classical ratchet, 4 = PQXDH + SPQR.
  final int messageVersion;

  /// PreKey messages only: the local keys the decrypt needs.
  final int? preKeyId;
  final int? signedPreKeyId;
  final int? kyberPreKeyId;

  /// PreKey messages only: the identity key the sender claims.
  final Uint8List? identityKey;

  const SignalCiphertextInfo({
    required this.isPreKey,
    required this.messageVersion,
    this.preKeyId,
    this.signedPreKeyId,
    this.kyberPreKeyId,
    this.identityKey,
  });
}

/// State of a stored session.
class SignalSessionInfo {
  /// 3 = X3DH, 4 = PQXDH.
  final int sessionVersion;

  /// True when the session runs the SPQR ratchet. A session that fell back to
  /// the classical double ratchet (a Dart 0.7.4 peer) must be re-established
  /// before Phase 2.
  final bool hasPqRatchet;

  /// False when libsignal refuses to encrypt on this session: its first
  /// message was never answered and it is older than libsignal's 30-day limit
  /// for unacknowledged sessions. A session the Dart libsignal client 0.7.4
  /// started and the peer never answered records no creation time, so it
  /// always counts as too old. Such a session is replaced from a fresh bundle;
  /// it stays in the record as a previous state and still decrypts.
  final bool canEncrypt;

  const SignalSessionInfo({required this.sessionVersion, required this.hasPqRatchet, required this.canEncrypt});
}

/// AM-1809 — the 1:1 Signal protocol on Rust libsignal v0.110.0
/// (`arx_signal_rust`), run against a [SignalProtocolStore].
///
/// Each operation loads the records it needs from the store, runs in Rust
/// against that snapshot (one synchronous call, on the calling isolate, as the
/// Dart implementation it replaces ran), and writes the returned records back. Nothing is
/// written when the Rust call fails. The engine takes no lock and opens no
/// transaction: callers hold the per-peer lock and, where the store has one,
/// run inside its transaction (see `runProtocolTransaction`), exactly as they
/// did around `SessionCipher` / `SessionBuilder`.
///
/// Failures surface as the Dart libsignal client exception types the rest of
/// the stack already handles ([NoSessionException],
/// [UntrustedIdentityException], [DuplicateMessageException],
/// [InvalidKeyIdException], [InvalidMessageException], [InvalidKeyException]),
/// plus [MalformedCiphertextException] from [inspect] and
/// [MissingKyberPreKeyException] for a new session without a Kyber prekey.
class RustSignalEngine {
  const RustSignalEngine();

  static Future<void>? _ready;

  /// Loads the Rust library once per isolate; later calls return the same
  /// future. Every engine operation calls it, so a native app needs no call
  /// of its own (though loading at start keeps the first message from paying
  /// for it, and lets synchronous signature verification use Rust).
  ///
  /// In the browser the library is the wasm-bindgen module at [webModuleUrl]
  /// (relative URLs resolve against the page). A web app calls this during
  /// bootstrap with the URL it serves the module from; without one the
  /// package's own default applies, which only `dart test -p chrome` serves.
  /// [webWasmBytes] hands the module its `.wasm` where it cannot fetch it
  /// (Node, in the web compile probes).
  static Future<void> ensureInitialized({String? webModuleUrl, Uint8List? webWasmBytes}) {
    return _ready ??=
        (webModuleUrl == null
                ? rust.initArxSignalRust(webWasmBytes: webWasmBytes)
                : rust.initArxSignalRust(webModuleUrl: webModuleUrl, webWasmBytes: webWasmBytes))
            .onError((Object error, StackTrace stack) {
              _ready = null;
              Error.throwWithStackTrace(error, stack);
            });
  }

  /// Starts a PQXDH session with [address] from [bundle], with the SPQR
  /// ratchet. A bundle without a Kyber prekey throws
  /// [MissingKyberPreKeyException] and writes nothing.
  Future<void> processPreKeyBundle(SignalProtocolStore store, SignalProtocolAddress address, PreKeyBundle bundle) async {
    await ensureInitialized();
    final SignalKyberPreKey? kyber = bundle is SignalPreKeyBundle ? bundle.kyberPreKey : null;
    if (kyber == null) throw MissingKyberPreKeyException(address);
    final ECPublicKey? oneTime = bundle.getPreKey();
    final rust.PreKeyBundleInput input = rust.PreKeyBundleInput(
      registrationId: _u32(bundle.getRegistrationId()),
      deviceId: bundle.getDeviceId(),
      preKeyId: oneTime == null ? null : bundle.getPreKeyId(),
      preKeyPublic: oneTime?.serialize(),
      signedPreKeyId: bundle.getSignedPreKeyId(),
      signedPreKeyPublic: bundle.getSignedPreKey()!.serialize(),
      signedPreKeySignature: Uint8List.fromList(bundle.getSignedPreKeySignature()!),
      identityKey: bundle.getIdentityKey().serialize(),
      kyberPreKeyId: kyber.id,
      kyberPreKeyPublic: kyber.publicKey,
      kyberPreKeySignature: kyber.signature,
    );
    await _checkTrusted(store, address, bundle.getIdentityKey(), Direction.sending);
    final rust.StoreSnapshot snapshot = await _snapshot(store, address);
    final rust.StoreChanges changes = _run(
      () => rust.processPreKeyBundle(store: snapshot, remote: _address(address), bundle: input),
      address,
      claimedIdentity: bundle.getIdentityKey(),
    );
    await _commit(store, changes);
  }

  /// Encrypts [plaintext] for [address] with its stored session.
  Future<SignalCiphertext> encrypt(SignalProtocolStore store, SignalProtocolAddress address, Uint8List plaintext) async {
    await ensureInitialized();
    final rust.StoreSnapshot snapshot = await _snapshot(store, address);
    final rust.EncryptOutput out = _run(() => rust.encrypt(store: snapshot, remote: _address(address), plaintext: plaintext), address);
    await _commit(store, out.changes);
    return SignalCiphertext(bytes: out.ciphertext, isPreKey: out.kind == rust.SignalMessageKind.preKey, messageVersion: out.messageVersion);
  }

  /// Reads what [ciphertext] is from its structure. No session is read and no
  /// crypto runs: a PreKey message and a whisper differ in their first field,
  /// so exactly one of the two parses. Throws [MalformedCiphertextException]
  /// when neither does.
  Future<SignalCiphertextInfo> inspect(Uint8List ciphertext) async {
    await ensureInitialized();
    final rust.CiphertextInfo info;
    try {
      info = rust.inspectCiphertext(ciphertext: ciphertext);
    } on rust.SignalBridgeError catch (e) {
      throw MalformedCiphertextException(e.message);
    }
    return SignalCiphertextInfo(
      isPreKey: info.kind == rust.SignalMessageKind.preKey,
      messageVersion: info.messageVersion,
      preKeyId: info.preKeyId,
      signedPreKeyId: info.signedPreKeyId,
      kyberPreKeyId: info.kyberPreKeyId,
      identityKey: info.identityKey,
    );
  }

  /// True for a PreKey message without a Kyber prekey that no stored session
  /// can read: there is none for [address], or it claims another identity key
  /// than the pinned one. Such a message could only start a classical (X3DH)
  /// session, so it is refused before anyone is asked to trust its key. A
  /// repeated first message of an established classical session is not one.
  Future<bool> needsMissingKyberPreKey(SignalProtocolStore store, SignalProtocolAddress address, SignalCiphertextInfo info) async {
    final Uint8List? claimed = info.identityKey;
    if (!info.isPreKey || info.kyberPreKeyId != null || claimed == null) return false;
    return !await store.containsSession(address) || await store.getIdentity(address) != IdentityKey.fromBytes(claimed, 0);
  }

  /// Decrypts [ciphertext] from [address] as the message type [info] names.
  /// A PreKey message consumes the one-time EC and Kyber prekeys it names
  /// (a last-resort Kyber key stays).
  Future<Uint8List> decrypt(
    SignalProtocolStore store,
    SignalProtocolAddress address,
    SignalCiphertextInfo info,
    Uint8List ciphertext,
  ) async {
    await ensureInitialized();
    if (await needsMissingKyberPreKey(store, address, info)) throw MissingKyberPreKeyException(address);
    final Uint8List? claimed = info.identityKey;
    if (claimed != null) {
      await _checkTrusted(store, address, IdentityKey.fromBytes(claimed, 0), Direction.receiving);
    }
    final rust.StoreSnapshot snapshot = await _snapshot(
      store,
      address,
      preKeyId: info.preKeyId,
      signedPreKeyId: info.signedPreKeyId,
      kyberPreKeyId: info.kyberPreKeyId,
    );
    final rust.DecryptOutput out = _run(
      () => rust.decrypt(
        store: snapshot,
        remote: _address(address),
        kind: info.isPreKey ? rust.SignalMessageKind.preKey : rust.SignalMessageKind.whisper,
        ciphertext: ciphertext,
      ),
      address,
      claimedIdentity: claimed == null ? null : IdentityKey.fromBytes(claimed, 0),
    );
    await _commit(store, out.changes);
    return out.plaintext;
  }

  /// State of the session stored for [address], or null when there is none.
  Future<SignalSessionInfo?> sessionInfo(SignalProtocolStore store, SignalProtocolAddress address) async {
    final Uint8List? record = await store.loadSessionBytes(address);
    if (record == null) return null;
    await ensureInitialized();
    final rust.SessionInfo info = _run(() => rust.sessionInfo(record: record), address);
    return SignalSessionInfo(sessionVersion: info.sessionVersion, hasPqRatchet: info.hasPqRatchetState, canEncrypt: info.canEncrypt);
  }

  // ── snapshot in ─────────────────────────────────────────────────────────

  Future<rust.StoreSnapshot> _snapshot(
    SignalProtocolStore store,
    SignalProtocolAddress address, {
    int? preKeyId,
    int? signedPreKeyId,
    int? kyberPreKeyId,
  }) async {
    final rust.SignalAddress remote = _address(address);
    final Uint8List? session = await store.loadSessionBytes(address);
    final IdentityKey? identity = await store.getIdentity(address);
    final Uint8List? kyber = kyberPreKeyId == null ? null : await store.loadKyberPreKey(kyberPreKeyId);
    return rust.StoreSnapshot(
      identityKeyPair: (await store.getIdentityKeyPair()).serialize(),
      registrationId: _u32(await store.getLocalRegistrationId()),
      sessions: <rust.AddressedRecord>[if (session != null) rust.AddressedRecord(address: remote, record: session)],
      identities: <rust.AddressedRecord>[if (identity != null) rust.AddressedRecord(address: remote, record: identity.serialize())],
      preKeys: <rust.IdRecord>[
        if (preKeyId != null && await store.containsPreKey(preKeyId))
          rust.IdRecord(id: preKeyId, record: (await store.loadPreKey(preKeyId)).serialize()),
      ],
      signedPreKeys: <rust.IdRecord>[
        if (signedPreKeyId != null && await store.containsSignedPreKey(signedPreKeyId))
          rust.IdRecord(id: signedPreKeyId, record: (await store.loadSignedPreKey(signedPreKeyId)).serialize()),
      ],
      kyberPreKeys: <rust.IdRecord>[if (kyber != null) rust.IdRecord(id: kyberPreKeyId!, record: kyber)],
    );
  }

  // ── changes out ─────────────────────────────────────────────────────────

  Future<void> _commit(SignalProtocolStore store, rust.StoreChanges changes) async {
    for (final rust.AddressedRecord identity in changes.identities) {
      await store.saveIdentity(_toDart(identity.address), IdentityKey.fromBytes(identity.record, 0));
    }
    for (final rust.AddressedRecord session in changes.sessions) {
      await store.storeSessionBytes(_toDart(session.address), session.record);
    }
    for (final int id in changes.removedPreKeyIds) {
      await store.removePreKey(id);
    }
    for (final int id in changes.usedKyberPreKeyIds) {
      await store.markKyberPreKeyUsed(id);
    }
  }

  // ── trust ───────────────────────────────────────────────────────────────

  /// The store's own trust decision for an identity key a peer claims, taken
  /// before any crypto runs. Rust then repeats the pinned-key comparison
  /// against the snapshot, so a store that only pins keys decides the same
  /// either way; a store with a stricter policy is still obeyed.
  Future<void> _checkTrusted(SignalProtocolStore store, SignalProtocolAddress address, IdentityKey claimed, Direction direction) async {
    if (!await store.isTrustedIdentity(address, claimed, direction)) {
      throw UntrustedIdentityException(address.getName(), claimed);
    }
  }

  // ── errors ──────────────────────────────────────────────────────────────

  /// Rust calls are synchronous FFI calls: a failure is thrown here, before
  /// anything is written.
  T _run<T>(T Function() call, SignalProtocolAddress address, {IdentityKey? claimedIdentity}) {
    try {
      return call();
    } on rust.SignalBridgeError catch (e, stack) {
      Error.throwWithStackTrace(_translate(e, address, claimedIdentity), stack);
    }
  }

  Object _translate(rust.SignalBridgeError e, SignalProtocolAddress address, IdentityKey? claimedIdentity) {
    switch (e.kind) {
      case rust.SignalErrorKind.noSession:
        return NoSessionException(e.message);
      case rust.SignalErrorKind.duplicateMessage:
        return DuplicateMessageException(e.message);
      case rust.SignalErrorKind.untrustedIdentity:
        return UntrustedIdentityException(address.getName(), claimedIdentity);
      case rust.SignalErrorKind.invalidKeyId:
        return InvalidKeyIdException(e.message);
      case rust.SignalErrorKind.invalidMessage:
        return InvalidMessageException(e.message);
      case rust.SignalErrorKind.invalidKey:
        return InvalidKeyException(e.message);
      case rust.SignalErrorKind.missingKyberPreKey:
        return MissingKyberPreKeyException(address);
      case rust.SignalErrorKind.invalidArgument:
      case rust.SignalErrorKind.internal:
        return e;
    }
  }

  rust.SignalAddress _address(SignalProtocolAddress address) =>
      rust.SignalAddress(name: address.getName(), deviceId: address.getDeviceId());

  SignalProtocolAddress _toDart(rust.SignalAddress address) => SignalProtocolAddress(address.name, address.deviceId);

  /// Registration ids travel as uint32 on the wire and across the bridge.
  int _u32(int value) => value & 0xFFFFFFFF;
}
