# ARX Messaging SDK

The SDK provides encrypted messaging and durable event delivery for Dart and Flutter applications. It includes native and browser bindings to Signal.

The [LICENSE](LICENSE) covers first-party code. [NOTICE](NOTICE) lists third-party components and their licenses.

| Package | Responsibility |
| --- | --- |
| `pipe_log` | Shared logging contract |
| `comm_pipe` | Transport, queues, retries, deduplication, ACK and persistence |
| `arx_signal_rust` | Native Rust and browser WASM bindings |
| `signal_crypto` | Identities, sessions, groups, file encryption and key storage |
| `signal_secure_messenger` | Application-facing messaging composition |

`arx_messaging_test_support` is a separate development-only helper exposing the
existing EventStore contract to host tests. It is not another runtime layer.

Runtime engines remain libsignal **0.74.1** and Dart Signal **0.7.4** for the
existing group/registration paths. `compat/v0_106` is a fixture project only.

To use the SDK, pin all its packages to the same Git commit and commit your application's `pubspec.lock`. The [build guide](docs/building.md) covers setup and platform requirements. The [integration guide](docs/integration.md) explains how to connect transport, storage and message handlers.

Published ARX build verification reports appear in [Releases](https://github.com/unusnullus/arx-messaging-sdk/releases). Choose your app version, build number and distribution to find the source revision. See [versioning](docs/versioning.md) for the release mapping.

[Verify a downloaded build](VERIFICATION.md) locally with `python3 scripts/verify_release.py <archive>`. The guide explains supported distributions, source digests and partial results.

[Standalone CI](https://github.com/unusnullus/arx-messaging-sdk/actions/workflows/validate.yml)
checks the desktop matrix, browsers, mobile example builds, generated bindings and
source scanning.
