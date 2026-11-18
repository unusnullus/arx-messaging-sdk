// AM-1809 — arx_signal_rust in the browser, through the thin wasm-bindgen
// layer in web/ instead of flutter_rust_bridge's web mode (which needs a
// cross-origin isolated page).
//
// [WasmArxSignalRustApi] implements the FRB-generated [ArxSignalRustApi] and
// is installed with `ArxSignalRust.initMock`, so `encrypt`, `decrypt` and the
// rest are the same Dart functions, with the same Dart types, on every
// platform. Values cross as plain JS objects (see web/src/lib.rs); every call
// returns `{ok: value}` or `{err: {kind, message}}`.

import 'dart:js_interop';
import 'dart:js_interop_unsafe';
import 'dart:typed_data';

import '../rust/api/types.dart';
import '../rust/frb_generated.dart';

/// Loads the wasm-bindgen module at [moduleUrl] (the generated
/// `arx_signal_web.js`; its `.wasm` is fetched from beside it) and returns
/// the API backed by it.
///
/// With [wasm] (the `.wasm` bytes, or a compiled `WebAssembly.Module`) the
/// module is initialised from it and fetches nothing: for a runtime where the
/// module's own `fetch` of a `file:` URL does not work (Node).
Future<WasmArxSignalRustApi> loadWasmArxSignalRust(String moduleUrl, {JSAny? wasm}) async {
  final module = await importModule(moduleUrl.toJS).toDart;
  if (wasm == null) {
    await module.callMethod<JSPromise<JSAny?>>('default'.toJS).toDart;
  } else {
    final options = JSObject()..setProperty('module_or_path'.toJS, wasm);
    await module.callMethod<JSPromise<JSAny?>>('default'.toJS, options).toDart;
  }
  return WasmArxSignalRustApi._(module);
}

class WasmArxSignalRustApi implements ArxSignalRustApi {
  WasmArxSignalRustApi._(this._module);

  final JSObject _module;

  T _call<T>(String name, T Function(JSAny? ok) decode, [JSAny? a, JSAny? b, JSAny? c, JSAny? d]) {
    final args = <JSAny?>[a, b, c, d];
    while (args.isNotEmpty && args.last == null) {
      args.removeLast();
    }
    final result = _module.callMethodVarArgs<JSObject>(name.toJS, args);
    final err = result.getProperty<JSObject?>('err'.toJS);
    if (err != null) {
      final kind = err.getProperty<JSString>('kind'.toJS).toDart;
      throw SignalBridgeError(
        kind: SignalErrorKind.values.firstWhere((k) => k.name == kind, orElse: () => SignalErrorKind.internal),
        message: err.getProperty<JSString>('message'.toJS).toDart,
      );
    }
    return decode(result.getProperty<JSAny?>('ok'.toJS));
  }

  @override
  int crateApiProtocolCiphertextVersion({required List<int> ciphertext}) => _call('ciphertextVersion', _int, _bytes(ciphertext));

  @override
  DecryptOutput crateApiProtocolDecrypt({
    required StoreSnapshot store,
    required SignalAddress remote,
    required SignalMessageKind kind,
    required List<int> ciphertext,
  }) => _call(
    'decrypt',
    (o) => DecryptOutput(plaintext: _readBytes(o, 'plaintext'), changes: _changes(_get(o, 'changes'))),
    _snapshot(store),
    _address(remote),
    kind.name.toJS,
    _bytes(ciphertext),
  );

  @override
  EncryptOutput crateApiProtocolEncrypt({required StoreSnapshot store, required SignalAddress remote, required List<int> plaintext}) =>
      _call(
        'encrypt',
        (o) => EncryptOutput(
          kind: SignalMessageKind.values.byName((_get(o, 'kind') as JSString).toDart),
          messageVersion: _readInt(o, 'messageVersion'),
          ciphertext: _readBytes(o, 'ciphertext'),
          changes: _changes(_get(o, 'changes')),
        ),
        _snapshot(store),
        _address(remote),
        _bytes(plaintext),
      );

  @override
  GeneratedIdentity crateApiProtocolGenerateIdentityKeyPair() =>
      _call('generateIdentityKeyPair', (o) => GeneratedIdentity(keyPair: _readBytes(o, 'keyPair'), publicKey: _readBytes(o, 'publicKey')));

  @override
  List<GeneratedKey> crateApiProtocolGenerateKyberPreKeys({required List<int> identityKeyPair, required int startId, required int count}) =>
      _call('generateKyberPreKeys', (o) => _list(o, _generatedKey), _bytes(identityKeyPair), startId.toJS, count.toJS);

  @override
  List<GeneratedKey> crateApiProtocolGeneratePreKeys({required int startId, required int count}) =>
      _call('generatePreKeys', (o) => _list(o, _generatedKey), startId.toJS, count.toJS);

  @override
  int crateApiProtocolGenerateRegistrationId() => _call('generateRegistrationId', _int);

  @override
  GeneratedKey crateApiProtocolGenerateSignedPreKey({required List<int> identityKeyPair, required int id}) =>
      _call('generateSignedPreKey', _generatedKey, _bytes(identityKeyPair), id.toJS);

  @override
  Uint8List crateApiSigningIdentitySign({required List<int> identityKeyPair, required List<int> message}) =>
      _call('identitySign', _toBytes, _bytes(identityKeyPair), _bytes(message));

  @override
  bool crateApiSigningIdentityVerify({required List<int> publicKey, required List<int> message, required List<int> signature}) =>
      _call('identityVerify', (o) => (o as JSBoolean).toDart, _bytes(publicKey), _bytes(message), _bytes(signature));

  @override
  Uint8List crateApiSigningPrivateKeySign({required List<int> privateKey, required List<int> message}) =>
      _call('privateKeySign', _toBytes, _bytes(privateKey), _bytes(message));

  @override
  StoreChanges crateApiProtocolProcessPreKeyBundle({
    required StoreSnapshot store,
    required SignalAddress remote,
    required PreKeyBundleInput bundle,
  }) => _call('processPreKeyBundle', _changes, _snapshot(store), _address(remote), _bundle(bundle));

  @override
  Uint8List crateApiSigningPublicKeyOf({required List<int> privateKey}) => _call('publicKeyOf', _toBytes, _bytes(privateKey));

  @override
  SessionInfo crateApiProtocolSessionInfo({required List<int> record}) => _call(
    'sessionInfo',
    (o) => SessionInfo(
      sessionVersion: _readInt(o, 'sessionVersion'),
      hasPqRatchetState: (_get(o, 'hasPqRatchetState') as JSBoolean).toDart,
      canEncrypt: (_get(o, 'canEncrypt') as JSBoolean).toDart,
    ),
    _bytes(record),
  );

  @override
  CiphertextInfo crateApiProtocolInspectCiphertext({required List<int> ciphertext}) => _call(
    'inspectCiphertext',
    (o) => CiphertextInfo(
      kind: SignalMessageKind.values.byName((_get(o, 'kind') as JSString).toDart),
      messageVersion: _readInt(o, 'messageVersion'),
      registrationId: _optInt(o, 'registrationId'),
      preKeyId: _optInt(o, 'preKeyId'),
      signedPreKeyId: _optInt(o, 'signedPreKeyId'),
      kyberPreKeyId: _optInt(o, 'kyberPreKeyId'),
      identityKey: _optBytes(o, 'identityKey'),
    ),
    _bytes(ciphertext),
  );

  @override
  KeyRecordInfo crateApiProtocolPreKeyRecordInfo({required List<int> record}) => _call('preKeyRecordInfo', _keyRecordInfo, _bytes(record));

  @override
  KeyRecordInfo crateApiProtocolSignedPreKeyRecordInfo({required List<int> record}) =>
      _call('signedPreKeyRecordInfo', _keyRecordInfo, _bytes(record));

  @override
  KeyRecordInfo crateApiProtocolKyberPreKeyRecordInfo({required List<int> record}) =>
      _call('kyberPreKeyRecordInfo', _keyRecordInfo, _bytes(record));

  @override
  Uint8List crateApiProtocolIdentityPublicKey({required List<int> identityKeyPair}) =>
      _call('identityPublicKey', _toBytes, _bytes(identityKeyPair));

  @override
  Future<StoreChanges> crateApiTypesStoreChangesDefault() async => StoreChanges(
    sessions: const [],
    identities: const [],
    replacedIdentities: const [],
    preKeys: const [],
    removedPreKeyIds: Uint32List(0),
    signedPreKeys: const [],
    kyberPreKeys: const [],
    usedKyberPreKeyIds: Uint32List(0),
  );

  @override
  Future<StoreSnapshot> crateApiTypesStoreSnapshotDefault() async => StoreSnapshot(
    identityKeyPair: Uint8List(0),
    registrationId: 0,
    sessions: const [],
    identities: const [],
    preKeys: const [],
    signedPreKeys: const [],
    kyberPreKeys: const [],
  );
}

// ------------------------------------------------------------ Dart → JS

JSUint8Array _bytes(List<int> v) => (v is Uint8List ? v : Uint8List.fromList(v)).toJS;

JSObject _object(Map<String, JSAny?> fields) {
  final o = JSObject();
  fields.forEach((k, v) {
    if (v != null) o.setProperty(k.toJS, v);
  });
  return o;
}

JSArray<JSObject> _array<T>(List<T> items, JSObject Function(T) f) => [for (final i in items) f(i)].toJS;

JSObject _address(SignalAddress a) => _object({'name': a.name.toJS, 'deviceId': a.deviceId.toJS});

JSObject _addressed(AddressedRecord r) => _object({'address': _address(r.address), 'record': _bytes(r.record)});

JSObject _idRecord(IdRecord r) => _object({'id': r.id.toJS, 'record': _bytes(r.record)});

JSObject _snapshot(StoreSnapshot s) => _object({
  'identityKeyPair': _bytes(s.identityKeyPair),
  'registrationId': s.registrationId.toJS,
  'sessions': _array(s.sessions, _addressed),
  'identities': _array(s.identities, _addressed),
  'preKeys': _array(s.preKeys, _idRecord),
  'signedPreKeys': _array(s.signedPreKeys, _idRecord),
  'kyberPreKeys': _array(s.kyberPreKeys, _idRecord),
});

JSObject _bundle(PreKeyBundleInput b) => _object({
  'registrationId': b.registrationId.toJS,
  'deviceId': b.deviceId.toJS,
  'preKeyId': b.preKeyId?.toJS,
  'preKeyPublic': b.preKeyPublic == null ? null : _bytes(b.preKeyPublic!),
  'signedPreKeyId': b.signedPreKeyId.toJS,
  'signedPreKeyPublic': _bytes(b.signedPreKeyPublic),
  'signedPreKeySignature': _bytes(b.signedPreKeySignature),
  'identityKey': _bytes(b.identityKey),
  'kyberPreKeyId': b.kyberPreKeyId?.toJS,
  'kyberPreKeyPublic': b.kyberPreKeyPublic == null ? null : _bytes(b.kyberPreKeyPublic!),
  'kyberPreKeySignature': b.kyberPreKeySignature == null ? null : _bytes(b.kyberPreKeySignature!),
});

// ------------------------------------------------------------ JS → Dart

JSAny? _get(JSAny? o, String key) => (o as JSObject).getProperty<JSAny?>(key.toJS);

int _int(JSAny? v) => (v as JSNumber).toDartInt;

int _readInt(JSAny? o, String key) => _int(_get(o, key));

/// serde writes `None` as `undefined` or `null`, depending on the serializer.
int? _optInt(JSAny? o, String key) {
  final v = _get(o, key);
  return v.isUndefinedOrNull ? null : _int(v);
}

Uint8List? _optBytes(JSAny? o, String key) {
  final v = _get(o, key);
  return v.isUndefinedOrNull ? null : _toBytes(v);
}

KeyRecordInfo _keyRecordInfo(JSAny? o) =>
    KeyRecordInfo(id: _readInt(o, 'id'), publicKey: _readBytes(o, 'publicKey'), signature: _readBytes(o, 'signature'));

Uint8List _toBytes(JSAny? v) => (v as JSUint8Array).toDart;

Uint8List _readBytes(JSAny? o, String key) => _toBytes(_get(o, key));

List<T> _list<T>(JSAny? v, T Function(JSAny?) f) => [for (final i in (v as JSArray<JSAny?>).toDart) f(i)];

Uint32List _ids(JSAny? v) => Uint32List.fromList(_list(v, _int));

SignalAddress _toAddress(JSAny? o) => SignalAddress(name: (_get(o, 'name') as JSString).toDart, deviceId: _readInt(o, 'deviceId'));

AddressedRecord _toAddressed(JSAny? o) => AddressedRecord(address: _toAddress(_get(o, 'address')), record: _readBytes(o, 'record'));

IdRecord _toIdRecord(JSAny? o) => IdRecord(id: _readInt(o, 'id'), record: _readBytes(o, 'record'));

GeneratedKey _generatedKey(JSAny? o) => GeneratedKey(
  id: _readInt(o, 'id'),
  record: _readBytes(o, 'record'),
  publicKey: _readBytes(o, 'publicKey'),
  signature: _readBytes(o, 'signature'),
);

StoreChanges _changes(JSAny? o) => StoreChanges(
  sessions: _list(_get(o, 'sessions'), _toAddressed),
  identities: _list(_get(o, 'identities'), _toAddressed),
  replacedIdentities: _list(_get(o, 'replacedIdentities'), _toAddress),
  preKeys: _list(_get(o, 'preKeys'), _toIdRecord),
  removedPreKeyIds: _ids(_get(o, 'removedPreKeyIds')),
  signedPreKeys: _list(_get(o, 'signedPreKeys'), _toIdRecord),
  kyberPreKeys: _list(_get(o, 'kyberPreKeys'), _toIdRecord),
  usedKyberPreKeyIds: _ids(_get(o, 'usedKyberPreKeyIds')),
);
