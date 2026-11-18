import 'package:flutter_rust_bridge_hooks/flutter_rust_bridge_hooks.dart';

/// AM-1809 — builds rust/ (libsignal v0.74.1 bridge) with cargo for the
/// target being built and registers it as a native code asset.
void main(List<String> args) async {
  await build(args, (input, output) async {
    await const FlutterRustBridgeNativeAssetsBuilder(cratePath: 'rust').run(input: input, output: output);
  });
}
