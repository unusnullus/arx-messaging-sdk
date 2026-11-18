import 'dart:convert';
import 'dart:typed_data';

/// Cleartext, self-identifying framing for group messages (PRD-154).
///
/// A group message is encrypted with a Sender Key, but the recipient must know
/// which group (and therefore which Sender Key) the message belongs to BEFORE
/// it can decrypt. Two things travel in the clear, in front of the ciphertext:
///
///  1. A 1-byte [magicByte] marker so the codec can tell a Sender-Key blob
///     apart from a pairwise `SignalMessage` (which never starts with this
///     byte) without relying on the wire event type or any side-channel field.
///  2. The group id, length-prefixed.
///
/// The group id is an identifier, not a secret — the message *content* stays
/// end-to-end encrypted inside [ciphertext]. The server already sees
/// sender/recipient/type per event, so a cleartext group id does not change
/// the metadata posture.
///
/// Layout: `[1-byte magic][2-byte big-endian id length N][N bytes UTF-8 id][ciphertext]`.
class GroupMessageFrame {
  const GroupMessageFrame({required this.groupId, required this.ciphertext});

  final String groupId;
  final Uint8List ciphertext;

  /// Leading byte that marks a Sender-Key group frame. Chosen so it cannot be
  /// the first byte of a libsignal `SignalMessage` (version byte ~0x33) nor a
  /// JSON plaintext payload (`{`/`[`), making frame detection unambiguous.
  static const int magicByte = 0xE2;

  /// Maximum group-id length the 2-byte length prefix can encode.
  static const int maxGroupIdBytes = 0xFFFF;

  /// Whether [bytes] (already base64-decoded) start with the frame marker.
  /// Cheap O(1) check used by the codec to route decryption.
  static bool looksLikeFrame(Uint8List bytes) => bytes.isNotEmpty && bytes[0] == magicByte;

  Uint8List toBytes() {
    final Uint8List idBytes = Uint8List.fromList(utf8.encode(groupId));
    if (idBytes.length > maxGroupIdBytes) {
      throw ArgumentError('group id too long to frame: ${idBytes.length} bytes (max $maxGroupIdBytes)');
    }
    final Uint8List out = Uint8List(3 + idBytes.length + ciphertext.length);
    out[0] = magicByte;
    out[1] = (idBytes.length >> 8) & 0xFF;
    out[2] = idBytes.length & 0xFF;
    out.setRange(3, 3 + idBytes.length, idBytes);
    out.setRange(3 + idBytes.length, out.length, ciphertext);
    return out;
  }

  /// Parses a framed group message. Throws [FormatException] when the bytes are
  /// too short, lack the [magicByte] marker, or the declared id length overruns
  /// the buffer.
  static GroupMessageFrame fromBytes(Uint8List bytes) {
    if (bytes.length < 3) {
      throw const FormatException('group message frame too short for header');
    }
    if (bytes[0] != magicByte) {
      throw const FormatException('group message frame missing magic marker');
    }
    final int idLen = (bytes[1] << 8) | bytes[2];
    if (bytes.length < 3 + idLen) {
      throw const FormatException('group message frame truncated: declared id length exceeds payload');
    }
    final String groupId = utf8.decode(bytes.sublist(3, 3 + idLen));
    final Uint8List ciphertext = Uint8List.fromList(bytes.sublist(3 + idLen));
    return GroupMessageFrame(groupId: groupId, ciphertext: ciphertext);
  }
}
