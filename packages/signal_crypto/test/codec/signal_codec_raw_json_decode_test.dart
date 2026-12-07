import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;

/// Policy mirroring server-push types that arrive as raw JSON on the wire.
const EncryptionPolicy kServerPushPolicy = EncryptionPolicy(
  plaintextEventTypes: <String>{'contacts', 'online_contacts', kPlaintextWireValue},
);

void main() {
  setUpAll(ensureSignalRustLoaded);
  late CodecTestEnv env;

  setUp(() async {
    env = CodecTestEnv();
    await env.setUp(policy: kServerPushPolicy);
  });

  tearDown(() => env.tearDown());

  group('SignalCodec.decode raw JSON', () {
    test('accepts raw JSON map (Pusher server push shape)', () async {
      const String raw = '{"contacts":[],"online_contacts":[],"timestamp":1775825981404}';
      final Map<String, dynamic> out = await env.bobCodec.decode(raw, senderId: '0', eventTypeWireValue: 'online_contacts');

      expect(out['timestamp'], 1775825981404);
      expect(out['contacts'], isEmpty);
    });

    // PRD-SC-01 §A1 — Pusher pushes a JSON array (e.g. a batch of contacts);
    // decode wraps it into `{'items': decoded}` so the adapter layer always
    // sees a Map<String, dynamic>.
    test('wraps raw JSON list under "items" key', () async {
      const String raw = '[1, 2, {"a": 1}]';
      final Map<String, dynamic> out = await env.bobCodec.decode(raw, senderId: '0', eventTypeWireValue: 'online_contacts');

      expect(out.keys.toList(), equals(<String>['items']));
      final List<dynamic> items = out['items'] as List<dynamic>;
      expect(items, hasLength(3));
      expect(items[0], equals(1));
      expect(items[1], equals(2));
      expect(items[2], equals(<String, dynamic>{'a': 1}));
    });

    test('wraps empty JSON list under "items" key', () async {
      const String raw = '[]';
      final Map<String, dynamic> out = await env.bobCodec.decode(raw, senderId: '0', eventTypeWireValue: 'online_contacts');

      expect(out.keys.toList(), equals(<String>['items']));
      expect(out['items'], isEmpty);
    });

    test('leading whitespace before "[" still routes through the list branch', () async {
      const String raw = '  \n[42]';
      final Map<String, dynamic> out = await env.bobCodec.decode(raw, senderId: '0', eventTypeWireValue: 'online_contacts');

      expect(out['items'], equals(<dynamic>[42]));
    });
  });
}
