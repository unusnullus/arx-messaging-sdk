import 'dart:io';

import 'package:comm_pipe/src/transport/impl/fetch_inbound_transport.dart' show HttpFetchGet;
import 'package:comm_pipe/src/transport/impl/http/default_http_web.dart' as web;
import 'package:comm_pipe/src/transport/impl/outbound_transport.dart' show HttpBatchPost;
import 'package:test/test.dart';

/// PRD-279E E.1 — the transports' built-in HTTP fallbacks sit behind a
/// conditional barrel (`default_http.dart`) so `dart:io` never enters a browser
/// compile unit. The VM never selects the web arm, so these tests read the
/// three files as text to pin the seam, and call the web arm directly — it has
/// no browser-only import, so the VM can run it.
///
/// Proven to fail (docs/conventions/testing.md Core Rule 5): with
/// `import 'dart:io';` added to the web arm, "only the io arm imports dart:io"
/// fails; with the barrel's guard spelled `dart.library.io`, "the barrel
/// selects the web arm under dart.library.js_interop" fails.
void main() {
  const String dir = 'lib/src/transport/impl/http';
  late String barrel;
  late String ioArm;
  late String webArm;

  setUpAll(() {
    barrel = File('$dir/default_http.dart').readAsStringSync();
    ioArm = File('$dir/default_http_io.dart').readAsStringSync();
    webArm = File('$dir/default_http_web.dart').readAsStringSync();
  });

  /// Every public column-0 declaration — function, getter, variable or const
  /// (the collector test/util/platform_target_web_arm_parity_test.dart uses).
  Set<String> publicTopLevelNames(String source) {
    final RegExp declaration = RegExp(r'^(?:final\s+|const\s+)?[A-Za-z_][\w<>?,\s]*?\s+(?:get\s+)?([A-Za-z_]\w*)\s*(?:\(|=>|;|=(?!=)|\{)');
    return <String>{
      for (final String line in source.split('\n'))
        if (declaration.firstMatch(line)?.group(1) case final String name when !name.startsWith('_')) name,
    };
  }

  test('the barrel selects the web arm under dart.library.js_interop, and exports nothing else', () {
    // `dart.library.io` is undefined in a web compile, so a guard on it would
    // silently take the io arm there — the idiom is the js_interop one
    // (PRD-279B §2.2, lib/util/platform_target.dart).
    final List<String> directives = RegExp(
      r'^(import|export) .*;$',
      multiLine: true,
    ).allMatches(barrel).map((RegExpMatch m) => m.group(0)!).toList();
    expect(directives, <String>["export 'default_http_io.dart' if (dart.library.js_interop) 'default_http_web.dart';"]);
  });

  test('both arms declare exactly the same public surface', () {
    final Set<String> io = publicTopLevelNames(ioArm);
    expect(io, <String>{'defaultBatchPost', 'defaultFetchGet'}, reason: 'the collector must see the io arm, or parity is vacuous');
    expect(publicTopLevelNames(webArm), io);
  });

  test("the web arm's functions have the signatures the transports tear them off as", () {
    // A compile-time check: a drifted parameter or return type in the web arm
    // stops this file compiling on the VM, instead of breaking only the
    // browser build. The io arm is checked the same way by the transports'
    // own `?? defaultBatchPost` / `?? defaultFetchGet`.
    const HttpBatchPost post = web.defaultBatchPost;
    const HttpFetchGet get = web.defaultFetchGet;
    expect(<Object>[post, get], hasLength(2));
  });

  test('only the io arm imports dart:io; the web arm imports no native-only dart: library', () {
    // Browser-safe SDK libraries (dart:async, dart:convert, …) are fine in the
    // web arm; the ones a browser build cannot use or must not contain are not.
    final RegExp nativeOnlyImport = RegExp(r'''^\s*(?:import|export)\s+['"]dart:(io|ffi|isolate|mirrors)['"]''', multiLine: true);
    expect(ioArm, contains("import 'dart:io';"));
    expect(nativeOnlyImport.hasMatch(webArm), isFalse, reason: 'either quote');
  });

  test('the web arm has no client: it throws, naming the config field a browser root must inject', () {
    expect(
      () => web.defaultBatchPost(
        uri: Uri.parse('https://example.invalid/batch'),
        headers: const <String, String>{},
        body: '',
        timeout: Duration.zero,
      ),
      throwsA(
        isA<UnsupportedError>().having((UnsupportedError e) => e.message, 'message', contains('HttpBatchOutboundTransportConfig.post')),
      ),
    );
    expect(
      () =>
          web.defaultFetchGet(uri: Uri.parse('https://example.invalid/events'), headers: const <String, String>{}, timeout: Duration.zero),
      throwsA(
        isA<UnsupportedError>().having((UnsupportedError e) => e.message, 'message', contains('HttpFetchInboundTransportConfig.get')),
      ),
    );
  });
}
