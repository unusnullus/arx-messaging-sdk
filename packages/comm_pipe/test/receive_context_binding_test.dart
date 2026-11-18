import 'dart:convert';
import 'dart:typed_data';

import 'package:comm_pipe/comm_pipe_core.dart';
import 'package:test/test.dart';

void main() {
  test('v1 matches the independently generated binary tuple vector', () {
    final ReceiveContextBinding binding = _binding();
    // Generated independently using Python hashlib + struct.pack('>I', n).
    expect(ReceiveContextBinding.version, 1);
    expect(binding.ciphertextDigest, '1ded3fa18ddf84fa594ac64edbf6d6aef561e2d5726842919fd43c77ec7ea4f8');
    // Public SHA-256 vector derived from the inert fixture above (AM-3235), not a credential.
    expect(binding.replayKey, '6fb1369458036d51f7c9c4d108d32ffb03f50d7ba5cdb63eca191fdcb6d368bc'); // gitleaks:allow
    expect(binding.contextDigest, 'd21af62948247f6f1168a61d1ad0f651482f887a6377b4b9ba923b40088fcd36');
    expect(binding.ciphertextDigest, isNot(binding.replayKey));
    expect(binding.replayKey, isNot(binding.contextDigest));
    binding.requireMatches(_binding());
  });

  test('different delivery aliases and base64 spellings find the same candidate', () {
    final Map<String, ReceiveContextBinding> deliveries = <String, ReceiveContextBinding>{
      'server-event-1': _binding(ciphertext: base64Decode('AAECA/8=')),
      'server-event-2': _binding(ciphertext: base64Decode('AAECA_8=')),
    };
    final ReceiveContextBinding first = deliveries['server-event-1']!;
    final ReceiveContextBinding alias = deliveries['server-event-2']!;
    expect(first.replayKey, alias.replayKey);
    first.requireMatches(alias);
    // Reusing the old outer ID with other bytes cannot retrieve that candidate.
    deliveries['server-event-1'] = _binding(ciphertext: Uint8List.fromList(<int>[0, 1, 2, 3, 254]));
    expect(first.replayKey, isNot(deliveries['server-event-1']!.replayKey));
    expect(() => first.requireMatches(deliveries['server-event-1']!), throwsA(isA<ReceiveContextMismatch>()));
  });

  for (final (String, ReceiveContextBinding Function(), bool) variation in <(String, ReceiveContextBinding Function(), bool)>[
    ('account generation', () => _binding(generation: 'account-generation-2'), false),
    ('local identity', () => _binding(localIdentity: Uint8List.fromList(<int>[5, 6, 8])), false),
    ('ciphertext', () => _binding(ciphertext: Uint8List.fromList(<int>[0, 1, 2, 3, 254])), false),
    ('canonical sender', () => _binding(sender: 'other-peer:device'), true),
    ('sender device', () => _binding(device: 2), true),
    ('identity pin', () => _binding(pin: Uint8List.fromList(<int>[8, 9, 11])), true),
    ('trust revision', () => _binding(revision: '43'), true),
    ('event type', () => _binding(type: 'message_deleted'), true),
    ('protocol routing', () => _binding(route: 'sender-key-v1'), true),
  ]) {
    test('rejects changed ${variation.$1}, even when candidate lookup matches', () {
      final ReceiveContextBinding original = _binding();
      final ReceiveContextBinding changed = variation.$2();
      expect(original.replayKey == changed.replayKey, variation.$3);
      expect(original.contextDigest, isNot(changed.contextDigest));
      expect(() => original.requireMatches(changed), throwsA(isA<ReceiveContextMismatch>()));
    });
  }

  test('field boundaries and embedded NUL cannot alias a different context', () {
    final ReceiveContextBinding first = _binding(type: 'ab', route: 'c');
    final ReceiveContextBinding second = _binding(type: 'a', route: 'bc');
    expect(first.replayKey, second.replayKey);
    expect(() => first.requireMatches(second), throwsA(isA<ReceiveContextMismatch>()));
    final ReceiveContextBinding nulFirst = _binding(type: 'a\u0000b', route: 'c');
    final ReceiveContextBinding nulSecond = _binding(type: 'a', route: 'b\u0000c');
    expect(() => nulFirst.requireMatches(nulSecond), throwsA(isA<ReceiveContextMismatch>()));
  });

  test('keeps exact Unicode, whitespace and case without permissive normalization', () {
    _binding(sender: 'peer-😀').requireMatches(_binding(sender: 'peer-😀'));
    for (final String sender in <String>['Peer:device', ' peer:device', 'peer:device ']) {
      expect(() => _binding().requireMatches(_binding(sender: sender)), throwsA(isA<ReceiveContextMismatch>()));
    }
    expect(() => _binding(sender: 'é').requireMatches(_binding(sender: 'e\u0301')), throwsA(isA<ReceiveContextMismatch>()));
  });

  test('opaque trust revisions are never parsed as counters or normalized', () {
    final String token = base64UrlEncode(List<int>.generate(32, (int index) => index));
    _binding(revision: token).requireMatches(_binding(revision: token));
    expect(() => _binding(revision: '42').requireMatches(_binding(revision: '042')), throwsA(isA<ReceiveContextMismatch>()));
    expect(
      () => _binding(revision: token).requireMatches(_binding(revision: token.substring(0, token.length - 1))),
      throwsA(isA<ReceiveContextMismatch>()),
    );
  });

  test('does not retain caller-owned identity, pin or ciphertext buffers', () {
    final Uint8List local = Uint8List.fromList(<int>[5, 6, 7]);
    final Uint8List pin = Uint8List.fromList(<int>[8, 9, 10]);
    final Uint8List cipher = Uint8List.fromList(<int>[0, 1, 2, 3, 255]);
    final ReceiveContextBinding snapshot = _binding(localIdentity: local, pin: pin, ciphertext: cipher);
    local.fillRange(0, local.length, 255);
    pin.fillRange(0, pin.length, 255);
    cipher.fillRange(0, cipher.length, 255);
    snapshot.requireMatches(_binding());
    expect(snapshot.replayKey, _binding().replayKey);
    expect(snapshot.ciphertextDigest, _binding().ciphertextDigest);
  });

  test('hashes only a byte view, including its offset and length', () {
    final Uint8List backing = Uint8List.fromList(<int>[99, 0, 1, 2, 3, 255, 88]);
    final Uint8List view = Uint8List.sublistView(backing, 1, 6);
    _binding(ciphertext: view).requireMatches(_binding());
    expect(_binding(ciphertext: backing).replayKey, isNot(_binding().replayKey));
  });

  for (final (String, ReceiveContextBinding Function()) invalid in <(String, ReceiveContextBinding Function())>[
    ('empty generation', () => _binding(generation: '')),
    ('empty sender', () => _binding(sender: '')),
    ('empty type', () => _binding(type: '')),
    ('empty routing', () => _binding(route: '')),
    ('oversized text', () => _binding(sender: 'x' * (ReceiveContextBinding.maxTextBytes + 1))),
    ('oversized UTF-8', () => _binding(sender: 'é' * 513)),
    ('unpaired high surrogate', () => _binding(sender: String.fromCharCode(0xd800))),
    ('unpaired low surrogate', () => _binding(sender: String.fromCharCode(0xdc00))),
    ('empty local identity', () => _binding(localIdentity: Uint8List(0))),
    ('empty pin', () => _binding(pin: Uint8List(0))),
    ('oversized local identity', () => _binding(localIdentity: Uint8List(ReceiveContextBinding.maxIdentityBytes + 1))),
    ('oversized pin', () => _binding(pin: Uint8List(ReceiveContextBinding.maxIdentityBytes + 1))),
    ('empty ciphertext', () => _binding(ciphertext: Uint8List(0))),
    ('negative device', () => _binding(device: -1)),
    ('oversized device', () => _binding(device: ReceiveContextBinding.maxDeviceId + 1)),
    ('empty trust revision', () => _binding(revision: '')),
    ('oversized trust revision', () => _binding(revision: 'r' * (ReceiveContextBinding.maxTextBytes + 1))),
    ('malformed trust revision', () => _binding(revision: String.fromCharCode(0xd800))),
  ]) {
    test('rejects ${invalid.$1} with a fixed diagnostic', () {
      expect(
        invalid.$2,
        throwsA(
          isA<ReceiveContextBindingInvalid>().having(
            (ReceiveContextBindingInvalid error) => error.toString(),
            'redacted diagnostic',
            'Invalid receive context binding.',
          ),
        ),
      );
    });
  }

  test('accepts the documented numeric and metadata boundaries', () {
    final ReceiveContextBinding binding = _binding(
      generation: 'g' * ReceiveContextBinding.maxTextBytes,
      sender: 'é' * 512,
      localIdentity: Uint8List(ReceiveContextBinding.maxIdentityBytes),
      pin: Uint8List(ReceiveContextBinding.maxIdentityBytes),
      device: ReceiveContextBinding.maxDeviceId,
      revision: 'r' * ReceiveContextBinding.maxTextBytes,
    );
    // Independent vectors also pin maximum-length text and device formatting.
    expect(binding.contextDigest, '8e1c403e41cdc58edb03e8faf3138727dfbe0d002781a21d9860e4521a96a223');
    expect(_binding(device: 0, revision: '0').contextDigest, '583d83e5ada3f389271bbb89219f821d8dc2e65c35d9a9a2ae88bd49fd2cc656');
  });

  test('implicit diagnostics reveal no binding metadata or digest', () {
    expect(_binding().toString(), 'ReceiveContextBinding(v1, redacted)');
    expect(const ReceiveContextMismatch().toString(), 'Receive context binding mismatch.');
  });
}

ReceiveContextBinding _binding({
  String generation = 'account-generation-1',
  Uint8List? localIdentity,
  String sender = 'peer:device',
  int device = 1,
  Uint8List? pin,
  String revision = '42',
  String type = 'direct_message',
  String route = 'pairwise-v1',
  Uint8List? ciphertext,
}) => ReceiveContextBinding.fromCiphertext(
  accountGeneration: generation,
  localIdentity: localIdentity ?? Uint8List.fromList(<int>[5, 6, 7]),
  senderAddr: sender,
  senderDeviceId: device,
  identityPin: pin ?? Uint8List.fromList(<int>[8, 9, 10]),
  trustRevision: revision,
  eventType: type,
  routingDiscriminator: route,
  ciphertext: ciphertext ?? Uint8List.fromList(<int>[0, 1, 2, 3, 255]),
);
