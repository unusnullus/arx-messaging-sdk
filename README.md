# ARX Messaging SDK

The SDK provides encrypted messaging and durable event delivery for Dart and
Flutter applications. It runs Signal's libsignal **v0.110.0** through a Rust
bridge on native platforms and WebAssembly in browsers.

## Verify an ARX build

Find your app version, build number and distribution in
[Releases](https://github.com/unusnullus/arx-messaging-sdk/releases).
Each distribution section links to the SDK revision and identifies its JSON
report. See [how to find the source for your build](docs/versioning.md).

For example, from a full Git clone of this SDK, check a downloaded APK with
the following command.

```sh
python3 scripts/verify_release.py ~/Downloads/ARX.apk
```

The [verification guide](VERIFICATION.md) lists the tools and supported
files for each platform. The verifier checks the archive and the packaged
Signal components. Version 2 reports also let you compare the source digests
of all five runtime packages with the build's recorded inputs. Flutter compiles
Dart code together with the application, so the verifier cannot independently
recover those packages from the compiled app.

## Integrate the SDK

Pin the packages to one full Git commit and commit your application's
`pubspec.lock`. Start with the [build guide](docs/building.md) for platform
requirements and the [integration guide](docs/integration.md) for storage,
transport and message handling.

| Package | Responsibility |
| --- | --- |
| [`signal_secure_messenger`](packages/signal_secure_messenger/) | Messaging API and coordination of transport and encryption |
| [`signal_crypto`](packages/signal_crypto/) | Identities, pairwise sessions, file encryption and key storage |
| [`arx_signal_rust`](packages/arx_signal_rust/) | Native and browser bindings to libsignal |
| [`comm_pipe`](packages/comm_pipe/) | Transport, durable queues, retries, deduplication and acknowledgements |
| [`pipe_log`](packages/pipe_log/) | Shared logging interface |

`arx_messaging_test_support` provides the EventStore contract for tests only.
Applications upgrading from `libsignal_protocol_dart` should follow the
[migration guide](docs/migrating-from-dart-signal.md).

## Source and licensing

The [source overview](docs/publication.md) describes the boundary between the
SDK and the application. First-party SDK code is licensed under
[AGPL-3.0-only](LICENSE). See [NOTICE](NOTICE) for third-party components
and their licenses.

See [Contributing](CONTRIBUTING.md) for local checks and
[standalone CI](https://github.com/unusnullus/arx-messaging-sdk/actions/workflows/validate.yml)
for desktop, browser, mobile, binding and source checks.
