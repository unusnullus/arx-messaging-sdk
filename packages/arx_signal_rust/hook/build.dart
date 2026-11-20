import 'dart:io';

import 'package:code_assets/code_assets.dart';
import 'package:flutter_rust_bridge_hooks/flutter_rust_bridge_hooks.dart';

import 'prebuilt.dart';

void main(List<String> args) async {
  await build(args, (input, output) async {
    if (!input.config.buildCodeAssets) return;
    if (input.userDefines['build_from_source'] == true || Platform.environment['ARX_SIGNAL_RUST_BUILD_FROM_SOURCE'] == '1') {
      final code = input.config.code;
      final env = <String, String>{};
      if (code.targetOS == OS.android) {
        // native_toolchain_rust 1.0.4+0 otherwise selects the API 35 wrappers.
        final triple = targetTriple(code);
        final prefix = triple == 'armv7-linux-androideabi' ? 'armv7a-linux-androideabi' : triple;
        final key = triple.replaceAll('-', '_');
        final bin = code.cCompiler!.compiler.resolve('.');
        final suffix = Platform.isWindows ? '.cmd' : '';
        final cc = bin.resolve('${prefix}24-clang$suffix').toFilePath();
        env['CC_$key'] = cc;
        env['CXX_$key'] = bin.resolve('${prefix}24-clang++$suffix').toFilePath();
        env['CARGO_TARGET_${key.toUpperCase()}_LINKER'] = cc;
      }
      await FlutterRustBridgeNativeAssetsBuilder(
        cratePath: 'rust',
        extraCargoBuildArgs: ['--locked'],
        extraCargoEnvironmentVariables: env,
      ).run(input: input, output: output);
      return;
    }
    await usePrebuilt(input, output);
  });
}
