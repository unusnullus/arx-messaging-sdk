# Source included in the SDK

The repository contains five runtime packages, a shared test-support package, Rust and browser sources, generated bindings, prebuilt libraries, build scripts and tests. The [license](../LICENSE) applies to first-party SDK code. The [third-party notices](../NOTICE) identify the licenses for the bundled components.

Applications supply their own event definitions, message handlers, authentication, storage adapters and platform lifecycle. ARX for iOS also uses Swift LibSignalClient directly in the app, its notification extension and its share extension. Those consumers are outside this repository. The [integration guide](integration.md) describes the application interfaces.
