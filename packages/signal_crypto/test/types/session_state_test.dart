import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_types.dart';
import 'package:test/test.dart';

import '../fixtures/dart_0_7_4_unanswered_session.dart';

/// AM-1809 — the read-only session view host code uses to check which
/// identities a stored session is bound to, on a record Dart 0.7.4 wrote.
void main() {
  Uint8List publicOf(String identityKeyPair) => Uint8List.fromList(
    base64Decode(identityKeyPair).sublist(2, 35),
  ); // field 1: tag, length 33, 0x05 key

  test('reads the identities and the sending chain of a 0.7.4 session', () {
    final SessionRecord record = SessionRecord.fromSerialized(
      base64Decode(kCarolSessionWithBob),
    );
    final SessionState state = record.sessionState;

    expect(
      state.getLocalIdentityKey().serialize(),
      publicOf(kCarolIdentityKeyPair),
    );
    expect(
      state.getRemoteIdentityKey()!.serialize(),
      publicOf(kBobIdentityKeyPair),
    );
    expect(state.hasSenderChain(), isTrue);
    expect(state.getSenderRatchetKey().serialize(), hasLength(33));
    expect(
      state.getSenderChainKey().index,
      1,
      reason: 'one PreKey message sent',
    );
    expect(record.previousSessionStates, isEmpty);
    expect(
      record.serialize(),
      base64Decode(kCarolSessionWithBob),
      reason: 'reading never changes the bytes',
    );
  });

  test('a fresh record has an empty state', () {
    final SessionRecord record = SessionRecord();
    expect(record.sessionState.getRemoteIdentityKey(), isNull);
    expect(record.sessionState.hasSenderChain(), isFalse);
    expect(record.previousSessionStates, isEmpty);
    expect(
      () => record.sessionState.getLocalIdentityKey(),
      throwsA(isA<InvalidKeyException>()),
    );
  });

  test('archived states are listed', () {
    final Uint8List current = base64Decode(kCarolSessionWithBob);
    // RecordStructure.currentSession (1) is the inner SessionStructure; reuse
    // it as one archived state (field 2).
    final SessionState inner = SessionRecord.fromSerialized(
      current,
    ).sessionState;
    final Uint8List sessionStructure = _field1(current);
    final Uint8List withArchive = Uint8List.fromList(<int>[
      ...current,
      0x12,
      ..._varint(sessionStructure.length),
      ...sessionStructure,
    ]);
    final SessionRecord record = SessionRecord.fromSerialized(withArchive);
    expect(record.previousSessionStates, hasLength(1));
    expect(
      record.previousSessionStates.single.getRemoteIdentityKey()!.serialize(),
      inner.getRemoteIdentityKey()!.serialize(),
    );
  });
}

Uint8List _field1(Uint8List record) {
  int i = 1;
  int len = 0;
  int shift = 0;
  while (true) {
    final int b = record[i++];
    len |= (b & 0x7f) << shift;
    if (b < 0x80) break;
    shift += 7;
  }
  return Uint8List.fromList(record.sublist(i, i + len));
}

List<int> _varint(int v) {
  final List<int> out = <int>[];
  while (v >= 0x80) {
    out.add((v & 0x7f) | 0x80);
    v >>= 7;
  }
  out.add(v);
  return out;
}
