import 'dart:io';

import 'package:test/test.dart';

/// PRD-279E E.1 — `comm_pipe_core.dart` is the barrel a browser imports, so the
/// native-only code must stay in the few files the full barrel adds on top of
/// it. The resolved proof — hosted packages and conditional imports followed —
/// is the host's closure walker (`scripts/check_web_import_closure_test.dart`),
/// which needs the app workspace. These checks run in this package's own CI:
/// they follow the core's closure INSIDE the package, through relative and
/// `package:comm_pipe/` edges and the browser branch of every conditional
/// import, so a core file reaching the store is caught here too.
///
/// Proven to fail (docs/conventions/testing.md Core Rule 5), each on its own:
/// `import 'dart:io';` re-added to `outbound_transport.dart`, or
/// `import "dart:io";` in `src/comm_pipe.dart` (either quote) — the importer
/// ratchet; `event_store_sqlite.dart` exported from the core barrel, or
/// `import '../store/impl/event_store_sqlite.dart';` in `comm_pipe_di.dart`, or
/// `comm_pipe_di.dart` importing `'../../comm_pipe.dart'` — the core-closure
/// walk.
void main() {
  /// Direct importers of a library a browser cannot compile or must not
  /// contain — each one is native-only by design.
  const Map<String, String> nativeOnly = <String, String>{
    'lib/src/store/impl/event_store_sqlite.dart': 'the SQLite store (PRD-279D)',
    'lib/src/store/impl/event_store_sqlite_schema.dart': "the SQLite store's schema",
    'lib/src/store/impl/file_sync.dart': "the sync of the SQLite store's file",
    'lib/src/store/impl/sqlcipher_key.dart': 'the SQLCipher key for the SQLite store (AM-1809)',
    'lib/src/transport/impl/http/default_http_io.dart': "the io arm of the transports' HTTP fallback",
    'lib/src/transport/impl/pusher_socket_io.dart': 'the io arm of the Windows realtime socket',
    'lib/src/utils/token_registration_util.dart': 'wallet token registration (tools and tests)',
  };

  /// A library a browser cannot compile, or must not carry (the wallet stack).
  bool isNativeOnlyLibrary(String uri) =>
      <String>{'dart:io', 'dart:ffi', 'dart:isolate', 'dart:mirrors'}.contains(uri) ||
      uri.startsWith('package:sqlite3/') ||
      uri.startsWith('package:web3dart/');

  final Uri libDir = Directory('lib').absolute.uri;
  late List<File> libFiles;
  String relative(Uri file) => 'lib/${file.path.substring(libDir.path.length)}';

  setUpAll(() {
    libFiles = Directory('lib').listSync(recursive: true).whereType<File>().where((File f) => f.path.endsWith('.dart')).toList();
  });

  test('the scan sees the package (an empty scan would pass every check below)', () {
    expect(libFiles.map((File f) => relative(f.absolute.uri)), contains('lib/src/comm_pipe.dart'));
    expect(
      _directives(File('lib/src/transport/impl/http/default_http.dart').readAsStringSync()),
      <_Directive>[const _Directive('default_http_io.dart', 'default_http_web.dart')],
      reason: 'the parser must see a conditional export, or the browser-branch walk is vacuous',
    );
  });

  test('native-only libraries are imported only by the native-only files — either quote, any branch', () {
    final Set<String> importers = <String>{
      for (final File f in libFiles)
        if (_directives(f.readAsStringSync()).any((_Directive d) => d.uris.any(isNativeOnlyLibrary))) relative(f.absolute.uri),
    };
    expect(importers, nativeOnly.keys.toSet());
  });

  test("the core barrel's closure, as a browser compiles it, reaches no native-only file and no native-only library", () {
    // Follows the browser branch of every conditional import through relative
    // and package:comm_pipe/ edges. Anything outside the package is the host
    // walker's to resolve.
    Uri? resolve(Uri from, String uri) => uri.startsWith('package:comm_pipe/')
        ? libDir.resolve(uri.substring('package:comm_pipe/'.length))
        : (uri.contains(':') ? null : from.resolve(uri));
    final Set<Uri> reached = <Uri>{};
    final Set<String> nativeLibraries = <String>{};
    final List<Uri> queue = <Uri>[libDir.resolve('comm_pipe_core.dart')];
    while (queue.isNotEmpty) {
      final Uri file = queue.removeLast();
      if (!reached.add(file)) {
        continue;
      }
      for (final _Directive d in _directives(File.fromUri(file).readAsStringSync())) {
        if (isNativeOnlyLibrary(d.browser)) {
          nativeLibraries.add('${d.browser} ← ${relative(file)}');
        }
        final Uri? next = resolve(file, d.browser);
        if (next != null) {
          queue.add(next);
        }
      }
    }
    final Set<String> files = reached.map(relative).toSet();
    expect(files.intersection(nativeOnly.keys.toSet()), isEmpty);
    expect(nativeLibraries, isEmpty);
    expect(files, isNot(contains('lib/comm_pipe.dart')), reason: 'the full barrel would bring the native-only files back');
    expect(
      files,
      contains('lib/src/transport/impl/http/default_http_web.dart'),
      reason: 'the walk must reach the seam, or it proves nothing',
    );
  });

  test('the full barrel is the core plus exactly the three public native-only parts', () {
    expect(_directives(File('lib/comm_pipe.dart').readAsStringSync()).map((_Directive d) => d.browser).toList(), <String>[
      'comm_pipe_core.dart',
      'src/store/impl/event_store_sqlite.dart',
      'src/store/impl/file_sync.dart',
      'src/utils/token_registration_util.dart',
    ]);
  });
}

/// One import/export directive: its default URI and, if it has one, the URI a
/// browser compile selects instead (`if (dart.library.js_interop) '…'`).
class _Directive {
  const _Directive(this.defaultUri, [this.webUri, this.allUris = const <String>[]]);

  final String defaultUri;
  final String? webUri;

  /// Every URI the directive names, whatever its condition.
  final List<String> allUris;

  String get browser => webUri ?? defaultUri;

  List<String> get uris => <String>[defaultUri, ...allUris];

  @override
  bool operator ==(Object other) => other is _Directive && other.defaultUri == defaultUri && other.webUri == webUri;

  @override
  int get hashCode => Object.hash(defaultUri, webUri);

  @override
  String toString() => webUri == null ? defaultUri : '$defaultUri if (js_interop) $webUri';
}

/// The import/export directives of [source], either quote style, spanning
/// lines. Good enough for this package's own sources; the host walker is the
/// resolved proof.
List<_Directive> _directives(String source) {
  final RegExp directive = RegExp(r'^\s*(?:import|export)\b[^;]*;', multiLine: true);
  final RegExp literal = RegExp(r'''['"]([^'"]+)['"]''');
  final RegExp webBranch = RegExp(r'''if\s*\(\s*dart\.library\.js_interop\s*\)\s*['"]([^'"]+)['"]''');
  return <_Directive>[
    for (final RegExpMatch d in directive.allMatches(source))
      if (literal.firstMatch(d.group(0)!) case final RegExpMatch first)
        _Directive(first.group(1)!, webBranch.firstMatch(d.group(0)!)?.group(1), <String>[
          for (final RegExpMatch m in literal.allMatches(d.group(0)!)) m.group(1)!,
        ]),
  ];
}
