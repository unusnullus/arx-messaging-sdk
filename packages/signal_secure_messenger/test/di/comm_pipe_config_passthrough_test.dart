// AM-3011 — a wiring guard over every place that builds a `CommPipeConfig`
// from a `SecureMessengerConfig`.
//
// Why a source-level guard and not a behavioural one. The TTL sweep's kill
// switch was reported unwired THREE times: the first fix wired comm_pipe's own
// two sites, the second added the field here and wired the two
// `signal_secure_messenger` sites, and the app's own site in
// `lib/di/secure_messenger_module.dart` was still missed. A behavioural test
// covers `SecureMessengerDI` (see secure_messenger_di_test.dart), but the
// other two sites compose their pipe inside the facade and nothing
// non-test-only reaches it — and widening the facade so a test could look
// through it is worse than the gap it would close (the analyzer rightly
// refuses to chain `@visibleForTesting` members into production code).
//
// It reads source text, so the matching has to be careful about exactly one
// thing: a line that LOOKS like the wiring but does not run. A reviewer broke
// the first version of this guard by commenting the forwarding out and leaving
// the text behind — 209 tests green with the kill switch unreachable, which is
// precisely the bug class the guard exists to catch. Comments are stripped
// before matching, so only live code counts.
import 'dart:io';

import 'package:test/test.dart';

void main() {
  group('SecureMessengerConfig → CommPipeConfig passthrough', () {
    // Paths are relative to each package root, with the repo root as the
    // fallback, so the guard works from either working directory.
    final String? hostRoot = Platform.environment['ARX_HOST_ROOT'];
    final Map<String, String> sites = <String, String>{
      'lib/src/di/secure_messenger_di.dart': 'packages/signal_secure_messenger/lib/src/di/secure_messenger_di.dart',
      'lib/src/secure_messenger_factory.dart': 'packages/signal_secure_messenger/lib/src/secure_messenger_factory.dart',
      // ARX integration CI supplies this explicitly (AM-4191); standalone SDK
      // CI checks its two owned sites without requiring the private application.
      if (hostRoot != null) '$hostRoot/lib/di/secure_messenger_module.dart': '$hostRoot/lib/di/secure_messenger_module.dart',
    };

    /// Removes `//` line comments and `/* */` blocks, so commented-out wiring
    /// cannot satisfy the guard. Crude but sufficient: these files contain no
    /// string literal holding `//`, and a false NEGATIVE here fails loudly
    /// rather than passing silently.
    String stripComments(String source) {
      final String withoutBlocks = source.replaceAll(RegExp(r'/\*.*?\*/', dotAll: true), '');
      return withoutBlocks.split('\n').where((String line) => !line.trimLeft().startsWith('//')).join('\n');
    }

    test('AM-3011 — every site forwards submittedRetention in LIVE code, not in a comment', () {
      for (final MapEntry<String, String> site in sites.entries) {
        File file = File(site.key);
        if (!file.existsSync()) file = File(site.value);
        expect(file.existsSync(), isTrue, reason: 'guard is stale: neither ${site.key} nor ${site.value} exists — update this test');

        final String live = stripComments(file.readAsStringSync());
        expect(
          live,
          contains('submittedRetention:'),
          reason:
              '${file.path} builds a CommPipeConfig/SecureMessengerConfig without forwarding '
              'submittedRetention in live code. That leaves the TTL sweep unreachable from that '
              'composition path, so turning the sweep off would need a code change there too. '
              '(A commented-out line does not count — that is how this guard was defeated once.)',
        );
      }
    });

    for (final String field in <String>['beforeQuarantine', 'mayKeepDecoded']) {
      test('AM-5301 — every site forwards $field', () {
        for (final MapEntry<String, String> site in sites.entries) {
          final File file = File(site.key).existsSync() ? File(site.key) : File(site.value);
          expect(stripComments(file.readAsStringSync()), contains('$field:'), reason: file.path);
        }
      });
    }

    test('the comment stripper is what makes this guard real', () {
      // Pinning the stripper itself: if it ever stops removing comments the
      // guard above silently becomes a text search that any TODO satisfies.
      expect(stripComments('  // submittedRetention: config.submittedRetention,'), isNot(contains('submittedRetention')));
      expect(stripComments('/* submittedRetention: x, */'), isNot(contains('submittedRetention')));
      expect(stripComments('  submittedRetention: config.submittedRetention,'), contains('submittedRetention'));
    });
  });
}
