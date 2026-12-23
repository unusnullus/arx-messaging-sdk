# Test the Signal bridge on a device

Run both [scenarios](lib/scenarios.dart) from this directory. Each uses two
Rust peers. The first checks PQXDH and SPQR. The second checks that a
prekey bundle without Kyber is refused. The SDK keeps older Dart interoperability
records in [fixture tests](../test/dart_fixture_test.dart).

```sh
flutter devices
flutter test integration_test -d macos
```

Replace `macos` with an iOS or Android device ID from `flutter devices`.
To run the checks interactively, use `flutter run` and tap **Run**.
The example uses the prebuilt Signal library by default. See the
[build guide](../../../docs/building.md) for platform tools and optional
builds from Rust source.

## iOS without a VM Service connection

If `flutter test` hangs at "Waiting for Dart VM Service url" (the phone does
not advertise it over mDNS), build with autorun and read the device log.

```bash
flutter build ios --release --dart-define=SPIKE_AUTORUN=true
xcrun devicectl device install app --device <udid> build/ios/Release-iphoneos/Runner.app
idevicesyslog -u <udid> -m AM1809 &
xcrun devicectl device process launch --terminate-existing --device <udid> pro.arx.spike.arxSignalRustExample
```

The app logs one `PASS` or `FAIL` line per scenario and then `AM1809 done`.
The final line indicates completion even if a scenario failed.

## Historical measurements (2026-11-09)

These results describe the earlier three-scenario suite. The current example
runs the two Rust scenarios described above.

| Device | Build | Result | Keygen (2 devices) | Handshake | Total (41 msgs) | Library |
| --- | --- | --- | --- | --- | --- | --- |
| macOS 27.2, Apple silicon | debug | 3/3 pass | 26 ms | 9 ms | 66 ms | — |
| Honor RMO-NX1, Android 13 | debug | 3/3 pass | 108 ms | 50 ms | 312 ms | 1.5 MB (arm64 .so) |
| iPhone, iOS 27.0.1 | release | 3/3 pass | 47 ms | 8 ms | 102 ms | 1.4 MB (framework) |
