# What the SDK includes

The [five runtime packages](../README.md#integrate-the-sdk) contain the Dart
messaging and transport code, Rust and browser sources, generated bindings
and prebuilt Signal components. The repository also includes build scripts,
tests, a shared test helper and a [device example](../packages/arx_signal_rust/example/README.md).

The runtime uses libsignal v0.74.1. The v0.106 compatibility project and
records produced by `libsignal_protocol_dart` 0.7.4 are test fixtures.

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
