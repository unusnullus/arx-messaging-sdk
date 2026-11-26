# arx_signal_rust_example

The example runs the `arx_signal_rust` checks (Rust ↔ Rust
PQXDH + SPQR, Rust ↔ Dart 0.7.4 X3DH) inside a real app on a device.

```bash
flutter test integration_test -d <macos | iOS device id | Android device id>
```

Or `flutter run` and tap **Run**. The example uses the prebuilt Signal library by default. See the [build guide](../../../docs/building.md) for platform tools and optional builds from Rust source.

## iOS without a VM Service connection

If `flutter test` hangs at "Waiting for Dart VM Service url" (the phone does
not advertise it over mDNS), build release with autorun and read the log:

```bash
flutter build ios --release --dart-define=SPIKE_AUTORUN=true
xcrun devicectl device install app --device <udid> build/ios/Release-iphoneos/Runner.app
idevicesyslog -u <udid> -m AM1809 &
xcrun devicectl device process launch --terminate-existing --device <udid> pro.arx.spike.arxSignalRustExample
```

## Results (2026-11-09)

| Device | Build | Result | Keygen (2 devices) | Handshake | Total (41 msgs) | Library |
| --- | --- | --- | --- | --- | --- | --- |
| macOS 27.2, Apple silicon | debug | 3/3 pass | 26 ms | 9 ms | 66 ms | — |
| Honor RMO-NX1, Android 13 | debug | 3/3 pass | 108 ms | 50 ms | 312 ms | 1.5 MB (arm64 .so) |
| iPhone, iOS 27.0.1 | release | 3/3 pass | 47 ms | 8 ms | 102 ms | 1.4 MB (framework) |
