import 'dart:typed_data';

import 'package:signal_crypto/src/codec/group_message_frame.dart';
import 'package:test/test.dart';

void main() {
  group('GroupMessageFrame', () {
    test('round-trips group id and ciphertext', () {
      final Uint8List ciphertext = Uint8List.fromList(<int>[1, 2, 3, 250, 0, 255]);
      final Uint8List bytes = GroupMessageFrame(groupId: 'group-1', ciphertext: ciphertext).toBytes();

      final GroupMessageFrame parsed = GroupMessageFrame.fromBytes(bytes);
      expect(parsed.groupId, equals('group-1'));
      expect(parsed.ciphertext, equals(ciphertext));
    });

    test('handles empty ciphertext', () {
      final Uint8List bytes = GroupMessageFrame(groupId: 'g', ciphertext: Uint8List(0)).toBytes();

      final GroupMessageFrame parsed = GroupMessageFrame.fromBytes(bytes);
      expect(parsed.groupId, equals('g'));
      expect(parsed.ciphertext, isEmpty);
    });

    test('handles a multi-byte (unicode) group id without truncating the ciphertext', () {
      final Uint8List ciphertext = Uint8List.fromList(<int>[9, 8, 7]);
      final Uint8List bytes = GroupMessageFrame(groupId: 'группа-Ω-🔐', ciphertext: ciphertext).toBytes();

      final GroupMessageFrame parsed = GroupMessageFrame.fromBytes(bytes);
      expect(parsed.groupId, equals('группа-Ω-🔐'));
      expect(parsed.ciphertext, equals(ciphertext));
    });

    test('throws FormatException on bytes too short for the header', () {
      expect(() => GroupMessageFrame.fromBytes(Uint8List.fromList(<int>[GroupMessageFrame.magicByte])), throwsFormatException);
    });

    test('throws FormatException when the magic marker is missing', () {
      // Looks like a length-prefixed blob but without the leading magic byte.
      final Uint8List noMagic = Uint8List.fromList(<int>[0x00, 0x01, 0x41, 0x99]);
      expect(() => GroupMessageFrame.fromBytes(noMagic), throwsFormatException);
    });

    test('throws FormatException when the declared id length overruns the buffer', () {
      // magic + header claims a 10-byte id but only one byte follows.
      final Uint8List truncated = Uint8List.fromList(<int>[GroupMessageFrame.magicByte, 0x00, 0x0A, 0x41]);
      expect(() => GroupMessageFrame.fromBytes(truncated), throwsFormatException);
    });

    test('looksLikeFrame is true only for the magic prefix', () {
      final Uint8List framed = GroupMessageFrame(groupId: 'g', ciphertext: Uint8List.fromList(<int>[1, 2])).toBytes();
      expect(GroupMessageFrame.looksLikeFrame(framed), isTrue);
      // A pairwise SignalMessage starts ~0x33, never the magic byte.
      expect(GroupMessageFrame.looksLikeFrame(Uint8List.fromList(<int>[0x33, 0x0A, 0x0B])), isFalse);
      expect(GroupMessageFrame.looksLikeFrame(Uint8List(0)), isFalse);
    });
  });
}
