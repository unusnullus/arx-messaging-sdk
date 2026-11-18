import 'dart:io';
import 'dart:typed_data';

import 'package:signal_crypto/src/codec/payload_decode/compressed_json_decode_io.dart' as decode_io;
import 'package:signal_crypto/src/codec/payload_decode/compressed_json_decode_web.dart' as decode_web;
import 'package:signal_crypto/src/protocol/gzip/gzip_platform_io.dart' as gzip_io;
import 'package:signal_crypto/src/protocol/gzip/gzip_platform_web.dart' as gzip_web;
import 'package:test/test.dart';

/// PRD-279F §4.2 — the message codec's two conditional barrels. The VM never
/// selects a web arm, so these tests read the sources as text to pin the
/// seams, and pin each web arm's signatures against the io arm's at compile
/// time. The resolved proof that `signal_codec.dart` reaches no `dart:io` /
/// `dart:isolate` in a browser build is the host's closure walker
/// (`scripts/check_web_import_closure_test.dart`); this runs in the package's
/// own CI too.
///
/// Proven to fail (docs/conventions/testing.md Core Rule 5): with
/// `import 'dart:isolate';` restored in `signal_codec.dart`, "the codec and
/// the compression service import neither" fails; with a barrel's guard
/// spelled `dart.library.io`, "each barrel selects its web arm" fails.
void main() {
  const Map<String, (String, String)> barrels = <String, (String, String)>{
    'lib/src/protocol/gzip/gzip_platform.dart': ('gzip_platform_io.dart', 'gzip_platform_web.dart'),
    'lib/src/codec/payload_decode/compressed_json_decode.dart': ('compressed_json_decode_io.dart', 'compressed_json_decode_web.dart'),
  };
  final RegExp directive = RegExp(r'^\s*(?:import|export)\b[^;]*;', multiLine: true);
  final RegExp nativeOnly = RegExp(r'''['"]dart:(io|isolate|ffi|mirrors)['"]''');
  String read(String path) => File(path).readAsStringSync();
  String dir(String path) => path.substring(0, path.lastIndexOf('/') + 1);

  /// Every public column-0 declaration — function, getter, variable or const.
  Set<String> publicTopLevelNames(String source) {
    // A type declaration names itself; anything else is a function, getter or
    // variable, whose type may be a record or parenthesised: `(int, int) f()`.
    final RegExp type = RegExp(
      r'^(?:(?:abstract|base|final|interface|sealed)\s+)*(?:class|mixin|enum|typedef|extension(?:\s+type)?)\s+([A-Za-z_]\w*)',
    );
    final RegExp declaration = RegExp(
      r'^(?:final\s+|const\s+)?[A-Za-z_(][\w<>?,\s()]*?\s+(?:get\s+)?([A-Za-z_]\w*)\s*(?:\(|=>|;|=(?!=)|\{)',
    );
    return <String>{
      for (final String line in source.split('\n'))
        if ((type.firstMatch(line) ?? declaration.firstMatch(line))?.group(1) case final String name when !name.startsWith('_')) name,
    };
  }

  barrels.forEach((String barrel, (String, String) arms) {
    test('$barrel selects its web arm under dart.library.js_interop, and nothing else', () {
      expect(directive.allMatches(read(barrel)).map((RegExpMatch m) => m.group(0)!.trim()).toList(), <String>[
        "export '${arms.$1}' if (dart.library.js_interop) '${arms.$2}';",
      ]);
    });

    test('${arms.$2} declares exactly the public surface of ${arms.$1}, and neither re-exports anything', () {
      final Set<String> io = publicTopLevelNames(read(dir(barrel) + arms.$1));
      expect(io, isNotEmpty, reason: 'the collector must see the io arm, or parity is vacuous');
      expect(publicTopLevelNames(read(dir(barrel) + arms.$2)), io);
      // An `export` in one arm widens its surface where the collector cannot see.
      final RegExp export = RegExp(r'^\s*export\b', multiLine: true);
      expect(export.hasMatch(read(dir(barrel) + arms.$1)), isFalse);
      expect(export.hasMatch(read(dir(barrel) + arms.$2)), isFalse);
    });

    test('${arms.$2} imports no dart:io, dart:isolate, dart:ffi or dart:mirrors — either quote', () {
      final List<String> offending = <String>[
        for (final RegExpMatch m in directive.allMatches(read(dir(barrel) + arms.$2)))
          if (nativeOnly.hasMatch(m.group(0)!)) m.group(0)!,
      ];
      expect(offending, isEmpty);
    });
  });

  test('the codec and the compression service import neither dart:io nor dart:isolate — the seams do', () {
    for (final String path in <String>['lib/src/codec/signal_codec.dart', 'lib/src/protocol/compression_service.dart']) {
      final List<String> offending = <String>[
        for (final RegExpMatch m in directive.allMatches(read(path)))
          if (nativeOnly.hasMatch(m.group(0)!)) m.group(0)!,
      ];
      expect(offending, isEmpty, reason: path);
    }
  });

  test("each web arm's functions have the io arm's signatures (a compile-time check)", () {
    // A drifted parameter or return type in a web arm stops this file
    // compiling on the VM, instead of breaking only the browser build.
    const List<Uint8List Function(Uint8List)> gzip = <Uint8List Function(Uint8List)>[
      gzip_io.gzipEncodeBytes,
      gzip_web.gzipEncodeBytes,
      gzip_io.gzipDecodeBytes,
      gzip_web.gzipDecodeBytes,
    ];
    const List<bool Function(int)> offThread = <bool Function(int)>[decode_io.decodeOffThread, decode_web.decodeOffThread];
    const List<Map<String, dynamic> Function(Uint8List)> inline = <Map<String, dynamic> Function(Uint8List)>[
      decode_io.decodeCompressedJson,
      decode_web.decodeCompressedJson,
    ];
    const List<Future<Map<String, dynamic>> Function(Uint8List)> isolate = <Future<Map<String, dynamic>> Function(Uint8List)>[
      decode_io.decodeCompressedJsonOffThread,
      decode_web.decodeCompressedJsonOffThread,
    ];
    expect(<int>[gzip.length, offThread.length, inline.length, isolate.length], <int>[4, 2, 2, 2]);
  });
}
