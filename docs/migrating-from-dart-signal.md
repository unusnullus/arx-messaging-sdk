# Migrating from libsignal_protocol_dart

Use this guide if your application still imports `libsignal_protocol_dart`
or sends group messages with Sender Keys. The SDK now defines its own Dart
value types and uses libsignal v0.110.0 through `arx_signal_rust` for session
operations, curve arithmetic and signatures.

Preserve existing account databases, `CypherKey` rows and serialized session
records. Sessions that `libsignal_protocol_dart` established keep working, but
no new session can be set up with a client that still runs it (see
[libsignal version](publication.md#libsignal-version)). Leave legacy
`SENDER_KEY` rows in place. The SDK no longer uses them.
Check [group delivery](#3-update-group-delivery) before rolling out an upgrade
to a mixed population of clients.

## 1. Update dependencies

Remove `libsignal_protocol_dart` from the application's `pubspec.yaml` once
you have replaced its imports. Pin all five SDK packages to the same Git
revision. This includes `arx_signal_rust`, which `comm_pipe` uses to generate
registration keys. Run `flutter pub get` and review the application lockfile.
Dependencies such as `adaptive_number`, `ed25519_edwards`, `optional` and
`x25519` may remain if other packages still use them.

## 2. Import the SDK value types

Replace imports of the old library and its internal files with the
[public types](../packages/signal_crypto/lib/signal_types.dart).

```dart
import 'package:signal_crypto/signal_types.dart';
```

`signal_crypto.dart`, `signal_crypto_stores.dart` and
`signal_crypto_messaging.dart` also export these types.

| Symbol | Notes |
| --- | --- |
| `SignalProtocolAddress` | `const`, `getName()`, `getDeviceId()`, `toString()` as before |
| `IdentityKey`, `IdentityKeyPair` | `IdentityKeyPair.fromSerialized`, `serialize()`, `getPublicKey()`, `getPrivateKey()` |
| `ECPublicKey`, `ECPrivateKey`, `ECKeyPair`, `DjbECPublicKey`, `DjbECPrivateKey` | `DjbECPublicKey` now has a content-based `hashCode` |
| `Curve` | `generateKeyPair`, `generateKeyPairFromPrivate`, `decodePoint`, `decodePointList`, `decodePrivatePoint`, `calculateSignature`, `verifySignature`. Key generation and signatures require the Rust bridge |
| `PreKeyRecord`, `SignedPreKeyRecord` | same protobuf bytes (`PreKeyRecordStructure`, `SignedPreKeyRecordStructure`) |
| `SessionRecord` | serialized bytes with read-only state views |
| `SessionRecord.sessionState`, `previousSessionStates` | read-only `SessionState` views with `getLocalIdentityKey()`, `getRemoteIdentityKey()`, `hasSenderChain()`, `getSenderRatchetKey()`, `getSenderChainKey().index` |
| `NumericFingerprintGenerator`, `Fingerprint` | same safety number and scannable bytes as 0.7.4 (`createFor` only) |
| `PreKeyBundle`, `Direction` | moved (were exported by the old library) |
| `DuplicateMessageException`, `InvalidKeyException`, `InvalidKeyIdException`, `InvalidMacException`, `InvalidMessageException`, `LegacyMessageException`, `NoSessionException`, `UntrustedIdentityException` | same names, constructors and `toString` text. `InvalidMessageException` no longer needs the `package:libsignal_protocol_dart/src/invalid_message_exception.dart` import |

Replace calls to the old `SessionBuilder`, `SessionCipher` and `KeyHelper`
with `SignalSessionService`, `SignalEncryptionService`,
`SignalDecryptionService` and `SignalKeyGenerator` as appropriate. For
in-memory stores and key helpers, see [test setup](#5-update-tests).

## 3. Update group delivery

Send one pairwise-encrypted copy per recipient device. Older clients that
send Sender Key frames cannot use that format to deliver messages to this
SDK. Update sending clients before relying on group delivery.

### Removed from `signal_crypto`

- `GroupEncryptionService`, `GroupDecryptionService`, `SkdmService`
- `SignalSenderKeyStore`, `SqliteSenderKeyStore`, `BufferingSenderKeyStore`,
  `InMemorySenderKeyStore` (from `testing.dart`)
- `SignalCodec`: `encodeGroup`, `decodeGroup`, `buildGroupDistributionMessage`,
  `processGroupDistributionMessage`, `deleteGroupSenderKey`,
  `hasGroupSenderKey`, and the constructor parameters `groupEncryptionService`,
  `groupDecryptionService`, `skdmService`

### Removed from `signal_secure_messenger`

- `SecureMessenger.sendGroupMessage`
- `CryptoPayloadAdapter.encodeGroupMessage`
- the `senderKeyStore` parameter of `SecureMessengerFactory.create`,
  `SecureMessengerFactory.createLightweight` and `LightweightSecureMessengerImpl`
- `SecureMessengerDI.register` no longer builds the Sender Key store or services

### Receiving legacy messages

`SignalCodec.isSenderKeyMessage` and `SignalCodec.rejectSenderKeyMessage`
handle legacy frames. `SignalEventCodec.decode` recognizes encryption type
`sk` or, when the type is absent, a group frame with the `0xE2` marker.
The Signal codec raises `DecryptionFailure` with `DecryptFailureKind.noSession`.
The adapter translates this to `CodecDecryptFailure` for quarantine.
`QuarantinedInboundEvent` carries the cleartext `groupId` when the SDK can
read it. Treat the message as undecryptable.

## 4. Update session handling and initialization

- Pass the serialized `PreKeySignalMessage` as a `Uint8List` to
  `SignalSessionService.processPreKeyMessage`.
- `SignalSessionStore`, `SignalIdentityKeyStore`, `SignalPreKeyStore` and
  `SignalSignedPreKeyStore` are standalone abstract classes. Update the
  imports in your store implementations and keep their method signatures.
- `SessionRecord()` creates a fresh record that serializes to zero bytes.
  `SessionRecord.fromSerialized(bytes)` preserves the original bytes and
  returns `false` from `isFresh()`. The `sessionState` and
  `previousSessionStates` accessors expose read-only views. For session
  metadata, use `SignalSessionService.sessionInfo`. To check whether a
  session can encrypt, call `hasUsableSession`.
- Load the bridge with `await RustSignalEngine.ensureInitialized()` or
  `await initArxSignalRust()` before synchronous key generation and signature
  operations. Calling `verifySync` before initialization throws `StateError`.
  `SignalKeyGenerator` loads the bridge automatically.
- `WalletRegistrationUtil.buildRegisterRequest` also requires initialization.
  `register()` loads the bridge itself. Registration still uses 33-byte
  `0x05`-prefixed public keys, 64-byte XEdDSA signatures and 100 prekeys
  by default, with IDs starting at zero.

## 5. Update tests

`package:signal_crypto/testing.dart` exports `generateIdentityKeyPair`,
`generateRegistrationId(bool)`, `generatePreKeys(start, count)`,
`generateSignedPreKey(identityKeyPair, id)` and `ensureSignalRustLoaded()` (use as
`setUpAll(ensureSignalRustLoaded)`). They replace the old library's `KeyHelper`-style
top-level functions in host tests.

The [compatibility tests](../packages/arx_signal_rust/test/dart_fixture_test.dart)
read frozen Dart 0.7.4 records. The [device example](../packages/arx_signal_rust/example/README.md)
uses Rust peers for both scenarios. `RustDevice.fromRecords` remains available
through `arx_signal_rust/testing.dart`. The old Dart fixture generators
`generate_state_fixtures.dart` and `generate_xeddsa_vectors.dart` have been retired.
