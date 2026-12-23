# What the SDK includes

The [five runtime packages](../README.md#integrate-the-sdk) contain the Dart
messaging and transport code, Rust and browser sources, generated bindings
and prebuilt Signal components. The repository also includes build scripts,
tests, a shared test helper and a [device example](../packages/arx_signal_rust/example/README.md).

The runtime uses libsignal v0.110.0. Records produced by
`libsignal_protocol_dart` 0.7.4 and by the SDK's earlier libsignal v0.74.1 are
test fixtures.

## libsignal version

What changes for an application that moves from libsignal v0.74.1:

- Established sessions carry on, including classical (X3DH) ones, and stored
  keys load unchanged.
- A new session needs a Kyber prekey. A prekey bundle without one, and an
  incoming X3DH PreKey message, fail with
  `SignalErrorKind.missingKyberPreKey` (`MissingKyberPreKeyException` in
  `signal_crypto` and `signal_secure_messenger`) and write nothing. See
  [post-quantum session setup](integration.md#post-quantum-session-setup).
- `postQuantumEnabled` and `PreKeyBundleBuilder.initiatePqxdh` have no effect,
  and `PreKeyBundleBuilder.build` and `SessionStartKeys` are removed.
- `SecureMessenger.ensureSessionWithBundle` takes the bundle's Kyber prekey.
- Device ids must be 1 to 127.
- Peers still on v0.74.1 interoperate, provided they publish Kyber prekeys.
- Do not go back. Session records written by v0.110.0 lose messages when
  v0.74.1 reads them again, so an application or web build that has shipped
  with this engine must not be replaced by one with the older engine.

## Application code

Applications supply event definitions, message handlers, authentication,
storage adapters and platform lifecycle code. The [integration guide](integration.md)
explains how those pieces interact with the SDK.

For example, in ARX 4.6.6 (build 901), the iOS app and notification service
extension use PushCore. This application component depends on the SDK's Rust
crate and is maintained outside this repository. The SDK package digests in
a [verification report](../VERIFICATION.md) do not cover PushCore or the
rest of the application.

## License and provenance

The [license](../LICENSE) applies to first-party SDK code.
[NOTICE](../NOTICE) identifies the licenses of bundled components.
See the [extraction record](extraction.md) for the original source snapshot
and how changes to imported files are tracked.
