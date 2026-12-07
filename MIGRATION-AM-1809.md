# AM-1809: libsignal_protocol_dart removed from the SDK

For the host app (arx-messnenger). Branch `am-1809-drop-dart-libsignal`.

No package in this repo depends on `libsignal_protocol_dart` any more. Sender
Keys (group ciphers) are gone, the Signal value types are the SDK's own, and
all curve and signature work runs in Rust (`arx_signal_rust`, libsignal
v0.74.1). Stored bytes are unchanged: existing databases, `CypherKey` rows and
ciphertexts keep working. `SENDER_KEY` rows are left in place and never read or
written.

## 1. Host pubspec

- Remove `libsignal_protocol_dart` from the host's `pubspec.yaml`. Transitive
  packages that only it pulled in (`adaptive_number`, `ed25519_edwards`,
  `optional`, `x25519`) drop out of the lockfile unless the host uses them.
- `comm_pipe` now depends on `arx_signal_rust` (path/git alongside the other
  SDK packages), for token-registration key generation.

## 2. New import path for the value types

```dart
import 'package:signal_crypto/signal_types.dart';
```

Also re-exported by `signal_crypto.dart`, `signal_crypto_stores.dart` and
`signal_crypto_messaging.dart`. Replace
`import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart'` with it
(`hide` clauses against the old library are no longer needed).

Provided, with the names and constructors the old classes had:

| Symbol | Notes |
| --- | --- |
| `SignalProtocolAddress` | `const`, `getName()`, `getDeviceId()`, `toString()` as before |
| `IdentityKey`, `IdentityKeyPair` | `IdentityKeyPair.fromSerialized`, `serialize()`, `getPublicKey()`, `getPrivateKey()` |
| `ECPublicKey`, `ECPrivateKey`, `ECKeyPair`, `DjbECPublicKey`, `DjbECPrivateKey` | `DjbECPublicKey` now has a content-based `hashCode` |
| `Curve` | `generateKeyPair`, `generateKeyPairFromPrivate`, `decodePoint`, `decodePointList`, `decodePrivatePoint`, `calculateSignature`, `verifySignature`; these run in Rust and throw `StateError` until the library is loaded |
| `PreKeyRecord`, `SignedPreKeyRecord` | same protobuf bytes (`PreKeyRecordStructure`, `SignedPreKeyRecordStructure`) |
| `SessionRecord` | opaque bytes, see section 4 |
| `SessionRecord.sessionState`, `previousSessionStates` | read-only `SessionState` view: `getLocalIdentityKey()`, `getRemoteIdentityKey()`, `hasSenderChain()`, `getSenderRatchetKey()`, `getSenderChainKey().index` |
| `NumericFingerprintGenerator`, `Fingerprint` | same safety number and scannable bytes as 0.7.4 (`createFor` only) |
| `PreKeyBundle`, `Direction` | moved (were exported by the old library) |
| `DuplicateMessageException`, `InvalidKeyException`, `InvalidKeyIdException`, `InvalidMacException`, `InvalidMessageException`, `LegacyMessageException`, `NoSessionException`, `UntrustedIdentityException` | same names, constructors and `toString` text. `InvalidMessageException` no longer needs the `package:libsignal_protocol_dart/src/invalid_message_exception.dart` import |

Not provided (they were in the old library): `SessionBuilder`, `SessionCipher`,
`SessionState`, `PreKeySignalMessage`, `SignalMessage`, `CiphertextMessage`,
`GroupSessionBuilder`, `GroupCipher`, `SenderKeyName`, `SenderKeyRecord`,
`SenderKeyDistributionMessageWrapper`, `KeyHelper`, `Fingerprint*`, the old
library's in-memory stores, and any exception class not listed above. Use
`SignalSessionService`, `SignalEncryptionService`, `SignalDecryptionService`
and `SignalKeyGenerator`, which already ran on Rust.

## 3. Removed public symbols (Sender Keys)

signal_crypto:

- `GroupEncryptionService`, `GroupDecryptionService`, `SkdmService`
- `SignalSenderKeyStore`, `SqliteSenderKeyStore`, `BufferingSenderKeyStore`,
  `InMemorySenderKeyStore` (from `testing.dart`)
- `SignalCodec`: `encodeGroup`, `decodeGroup`, `buildGroupDistributionMessage`,
  `processGroupDistributionMessage`, `deleteGroupSenderKey`,
  `hasGroupSenderKey`, and the constructor parameters `groupEncryptionService`,
  `groupDecryptionService`, `skdmService`
- Added: `SignalCodec.isSenderKeyMessage` and `SignalCodec.rejectSenderKeyMessage`

signal_secure_messenger:

- `SecureMessenger.sendGroupMessage`
- `CryptoPayloadAdapter.encodeGroupMessage`
- the `senderKeyStore` parameter of `SecureMessengerFactory.create`,
  `SecureMessengerFactory.createLightweight` and `LightweightSecureMessengerImpl`
- `SecureMessengerDI.register` no longer builds the Sender Key store or services

Kept: `QuarantinedInboundEvent` and its `groupId`, `GroupMessageFrame`, the
`senderKeyEncryptionType` (`'sk'`) constant, and the `SENDER_KEY` rows.

Behaviour: an inbound Sender-Key frame (`sk` encryption type, or the 0xE2 frame
marker) is no longer decrypted. `SignalEventCodec.decode` returns a
`CodecDecryptFailure` with `DecryptFailureKind.noSession`, which takes the
quarantine path with the cleartext `groupId`. It does not throw and is not
dropped silently. No new `DecryptFailureKind` value was added.

## 4. Changed signatures and behaviour

- `SignalSessionService.processPreKeyMessage(address, Uint8List)` takes the
  serialized `PreKeySignalMessage`, not a `PreKeySignalMessage` object.
- `SignalSessionStore`, `SignalIdentityKeyStore`, `SignalPreKeyStore`,
  `SignalSignedPreKeyStore` are plain abstract classes; they no longer
  `extend` the old library's `SessionStore`, `IdentityKeyStore`, `PreKeyStore`,
  `SignedPreKeyStore`. Host implementations keep their method signatures and
  change only the import.
- `SessionRecord` is opaque: `SessionRecord()` (no session, `isFresh()` true,
  serializes to no bytes), `SessionRecord.fromSerialized(bytes)`, `serialize()`
  returns exactly the bytes it was given, `isFresh()`. `sessionState`,
  `archiveCurrentState()`, `getSessionState()` and the other `SessionState`
  accessors are gone; use `SignalSessionService.sessionInfo` /
  `hasUsableSession`. A freshly loaded unknown address returns a fresh record
  whose `serialize()` is empty (the old library returned non-empty bytes).
- Records parsed from bytes serialize back to the original bytes.
- `verifySync` (identity signatures) is Rust-only and throws `StateError` while
  the Rust library is not loaded. Before, it fell back to the Dart library.
  Once loaded, malformed keys or signatures give `false`.
- Sync key generation and `Curve` operations need the library loaded
  (`await RustSignalEngine.ensureInitialized()`, or `initArxSignalRust()`).
  `SignalKeyGenerator` and the services load it themselves.
- `comm_pipe`: `WalletRegistrationUtil.buildRegisterRequest` (sync) generates
  keys through Rust and throws `StateError` if the library is not loaded;
  `register()` loads it itself. Output shape is unchanged (33-byte `0x05` public
  keys, 64-byte XEdDSA signature, prekey ids from 0, 100 prekeys by default).

## 5. Test helpers

`package:signal_crypto/testing.dart` now exports the sync `generateIdentityKeyPair`,
`generateRegistrationId(bool)`, `generatePreKeys(start, count)`,
`generateSignedPreKey(identityKeyPair, id)` and `ensureSignalRustLoaded()` (use as
`setUpAll(ensureSignalRustLoaded)`). They replace the old library's `KeyHelper`-style
top-level functions in host tests.

## 6. arx_signal_rust (tests and tools, not the runtime API)

- Runtime API is unchanged (the Rust sources and generated bindings were not
  touched).
- `RustDevice.fromRecords` and `lib/testing.dart` stay.
- Removed `tool/generate_state_fixtures.dart` and `tool/generate_xeddsa_vectors.dart`
  (they needed the old library). The fixtures they wrote stay under `test/fixtures/`.
- The live Dart-peer tests are replaced by Rust-only scenarios and
  `test/dart_fixture_test.dart`, which uses the frozen Dart 0.7.4 records.
