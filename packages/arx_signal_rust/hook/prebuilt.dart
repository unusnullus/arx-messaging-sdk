import 'dart:convert';
import 'dart:io';

import 'package:code_assets/code_assets.dart';
import 'package:crypto/crypto.dart';
import 'package:flutter_rust_bridge_hooks/flutter_rust_bridge_hooks.dart';

const refresh = 'tool/build_prebuilt.sh';
const bindingName = 'src/rust/frb_generated.io.dart';

String targetTriple(CodeConfig code) => switch ((code.targetOS, code.targetArchitecture)) {
  (OS.android, Architecture.arm) => 'armv7-linux-androideabi',
  (OS.android, Architecture.arm64) => 'aarch64-linux-android',
  (OS.android, Architecture.x64) => 'x86_64-linux-android',
  (OS.iOS, Architecture.arm64) when code.iOS.targetSdk == IOSSdk.iPhoneSimulator => 'aarch64-apple-ios-sim',
  (OS.iOS, Architecture.arm64) when code.iOS.targetSdk == IOSSdk.iPhoneOS => 'aarch64-apple-ios',
  (OS.iOS, Architecture.x64) when code.iOS.targetSdk == IOSSdk.iPhoneSimulator => 'x86_64-apple-ios',
  (OS.macOS, Architecture.arm64) => 'aarch64-apple-darwin',
  (OS.macOS, Architecture.x64) => 'x86_64-apple-darwin',
  (OS.linux, Architecture.arm64) => 'aarch64-unknown-linux-gnu',
  (OS.linux, Architecture.x64) => 'x86_64-unknown-linux-gnu',
  (OS.windows, Architecture.x64) => 'x86_64-pc-windows-msvc',
  _ => throw UnsupportedError('Unsupported Signal target ${code.targetOS}/${code.targetArchitecture}. See $refresh.'),
};

// Hash sorted package-relative paths and their content digests. Track directory
// membership as well as file bytes so adding a source invalidates a warm hook.
Future<String> sourceFingerprint(Uri root, void Function(Uri) track) async {
  final files = <String, File>{};
  Future<void> collect(Directory directory) async {
    track(directory.uri);
    await for (final entry in directory.list(followLinks: false)) {
      final relative = entry.uri.path.substring(root.path.length);
      if (relative == 'rust/target/' || relative == 'web/target/') continue;
      if (entry is Directory) {
        await collect(entry);
      } else if (entry is File) {
        files[relative] = entry;
        track(entry.uri);
      } else {
        throw FormatException('Unexpected source entry $relative');
      }
    }
  }

  for (final path in ['rust/', 'lib/src/rust/', 'web/']) {
    await collect(Directory.fromUri(root.resolve(path)));
  }
  final rows = StringBuffer();
  for (final path in files.keys.toList()..sort()) {
    rows.writeln('${await sha256.bind(files[path]!.openRead()).first}  $path');
  }
  return sha256.convert(utf8.encode(rows.toString())).toString();
}

Future<void> usePrebuilt(BuildInput input, BuildOutputBuilder output) async {
  if (!input.config.buildCodeAssets) return;
  final code = input.config.code;
  final triple = targetTriple(code);
  Never fail(String message) => throw StateError('Signal $triple: $message. Refresh with $refresh.');
  final manifestFile = File.fromUri(input.packageRoot.resolve('prebuilt/manifest.json'));
  if (!await manifestFile.exists()) fail('missing manifest');
  output.dependencies.add(manifestFile.uri);
  final manifest = jsonDecode(await manifestFile.readAsString()) as Map<String, dynamic>;
  final entry = (manifest['native'] as Map<String, dynamic>)[triple] as Map<String, dynamic>?;
  if (entry == null) fail('missing prebuilt target');
  if (manifest['source_sha256'] != await sourceFingerprint(input.packageRoot, output.dependencies.add)) {
    fail('source fingerprint mismatch');
  }
  final linkMode = switch (entry['link_mode']) {
    'dynamic_loading_bundle' => DynamicLoadingBundled(),
    'static' => StaticLinking(),
    _ => fail('unsupported link mode'),
  };
  final filename = code.targetOS.libraryFileName('arx_signal_rust', linkMode);
  final path = 'prebuilt/native/$triple/$filename';
  if (entry['filename'] != filename || entry['path'] != path || entry['asset_name'] != bindingName) {
    fail('unexpected asset identity or path');
  }
  if ((code.linkModePreference == LinkModePreference.static && linkMode is! StaticLinking) ||
      (code.linkModePreference == LinkModePreference.dynamic && linkMode is! DynamicLoadingBundled)) {
    fail('incompatible link mode');
  }
  final source = File.fromUri(input.packageRoot.resolve(path));
  if (!await source.exists()) fail('missing $filename');
  output.dependencies.add(source.uri);
  final dir = await Directory.fromUri(input.outputDirectory).create(recursive: true);
  final copy = await source.copy(File.fromUri(dir.uri.resolve(filename)).path);
  if ((await sha256.bind(copy.openRead()).first).toString() != entry['sha256']) {
    await copy.delete();
    fail('SHA-256 mismatch for $filename');
  }
  output.assets.code.add(CodeAsset(package: input.packageName, name: bindingName, linkMode: linkMode, file: copy.uri));
}
