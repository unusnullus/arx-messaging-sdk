@TestOn('vm')
library;

import 'dart:convert';
import 'dart:io';

import 'package:code_assets/code_assets.dart';
import 'package:crypto/crypto.dart';
import 'package:flutter_rust_bridge_hooks/flutter_rust_bridge_hooks.dart';
import 'package:test/test.dart';

import '../hook/prebuilt.dart';

void main() {
  late Directory root;
  late BuildInput input;
  late File binary;
  late File source;
  late File manifestFile;
  late String triple;
  late Map<String, Object?> manifest;

  setUp(() async {
    root = await Directory.systemTemp.createTemp('signal-hook-test-');
    addTearDown(() => root.delete(recursive: true));
    final config = {
      'build_asset_types': ['code_assets/code'],
      'extensions': {
        'code_assets': {
          'target_os': OS.current.name,
          'target_architecture': Architecture.current.name,
          'link_mode_preference': 'dynamic',
          if (Platform.isMacOS) 'macos': {'target_version': 12},
        },
      },
      'linking_enabled': false,
    };
    input = BuildInput({
      'assets': <String, Object?>{},
      'config': config,
      'out_file': root.uri.resolve('output.json').toFilePath(),
      'out_dir_shared': root.uri.resolve('outputs/').toFilePath(),
      'package_name': 'arx_signal_rust',
      'package_root': root.uri.toFilePath(),
      'user_defines': <String, Object?>{},
    });
    triple = targetTriple(input.config.code);
    for (final path in ['rust', 'web', 'lib/src/rust']) {
      await Directory.fromUri(root.uri.resolve(path)).create(recursive: true);
    }
    source = File.fromUri(root.uri.resolve('rust/Cargo.toml'));
    await source.writeAsString('fixture');
    final name = OS.current.libraryFileName('arx_signal_rust', DynamicLoadingBundled());
    final path = 'prebuilt/native/$triple/$name';
    binary = File.fromUri(root.uri.resolve(path));
    await binary.parent.create(recursive: true);
    final bytes = [1, 3, 5, 7];
    await binary.writeAsBytes(bytes);
    manifest = {
      'source_sha256': await sourceFingerprint(root.uri, (_) {}),
      'native': {
        triple: {
          'filename': name,
          'path': path,
          'asset_name': bindingName,
          'link_mode': 'dynamic_loading_bundle',
          'sha256': sha256.convert(bytes).toString(),
        },
      },
    };
    manifestFile = File.fromUri(root.uri.resolve('prebuilt/manifest.json'));
    await manifestFile.writeAsString(jsonEncode(manifest));
  });

  test('registers the verified copy with the original code asset identity', () async {
    final output = BuildOutputBuilder();
    await usePrebuilt(input, output);
    final asset = output.build().assets.code.single;
    expect(asset.id, 'package:arx_signal_rust/$bindingName');
    expect(asset.linkMode, isA<DynamicLoadingBundled>());
    expect(asset.file, isNot(binary.uri));
    expect(await File.fromUri(asset.file!).readAsBytes(), await binary.readAsBytes());
  });

  test('corrupt binary fails before registering an asset', () async {
    await binary.writeAsString('corrupt');
    final output = BuildOutputBuilder();
    await expectLater(usePrebuilt(input, output), throwsA(predicate((e) => e.toString().contains('SHA-256 mismatch'))));
    expect(output.build().assets.code, isEmpty);
  });

  test('missing target reports the target and refresh command', () async {
    manifest['native'] = <String, Object?>{};
    await manifestFile.writeAsString(jsonEncode(manifest));
    await expectLater(
      usePrebuilt(input, BuildOutputBuilder()),
      throwsA(predicate((e) => e.toString().contains(triple) && e.toString().contains(refresh))),
    );
  });

  test('editing source invalidates a previously valid artifact', () async {
    await source.writeAsString('changed');
    await expectLater(
      usePrebuilt(input, BuildOutputBuilder()),
      throwsA(predicate((e) => e.toString().contains('source fingerprint mismatch'))),
    );
  });
}
