# ARX Messaging SDK

Private candidate for AM-4190, hosted at
[unusnullus/arx-messaging-sdk](https://github.com/unusnullus/arx-messaging-sdk).
ARX licenses its own SDK code under [AGPL-3.0-only](LICENSE). Third-party components retain their respective licenses and notices. See [NOTICE](NOTICE) and the [publication scope](docs/publication.md).

This is the existing ARX messaging implementation, extracted at
`120be8e734dae17f81cf31f26d1416ff6a77775e`. ARX 4.5.8+838 uses SDK revision
`f52e4b88ffe5cbf4d79fc44d03ec1a688f6a6071`.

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

Start with [building and testing](docs/building.md), the
[architecture and integration contract](docs/integration.md), and the
[extraction report](docs/extraction.md). Exact input hashes are in `provenance/`.
The example and default tests use synthetic data; no production credentials are needed.

There is no automatic release or publication workflow. All packages retain
`publish_to: none`. A future consumer must pin one full repository SHA for all
packages and commit its lockfile. A root SDK lockfile does not override an
application's dependency resolution: the host must compare its own resolved graph.

[Standalone CI](https://github.com/unusnullus/arx-messaging-sdk/actions/workflows/validate.yml)
checks the desktop matrix, browsers, mobile example builds, generated bindings and
source safety. CI does not publish packages or change ARX dependencies.
