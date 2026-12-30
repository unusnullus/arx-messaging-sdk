import 'dart:typed_data';

import 'package:archive/archive.dart';

import 'unpack_limit.dart';

/// Deflate's hard upper bound on expansion. No valid stream inflates to more
/// than this many bytes per input byte, so a trailer claiming more is a lie.
const int _kMaxDeflateExpansion = 1032;

/// Compresses [input] with `package:archive`'s pure-Dart gzip, at `dart:io`'s
/// default level (6).
Uint8List gzipEncodeBytes(Uint8List input) => const GZipEncoderWeb().encodeBytes(input, level: 6);

/// Decompresses the single gzip member [input] with `package:archive`'s pure-Dart
/// inflate, and fails closed wherever that inflater would not.
///
/// Four problems in archive 4.0.7's decoder, each handled here:
/// - **No signature check.** Without the gzip signature it falls back to
///   archive's zlib decoder, so zlib input decodes in full and anything else
///   decodes to empty output. **Fix:** the RFC 1952 header is checked first,
///   including the reserved flags and the optional header CRC, as zlib checks
///   them.
/// - **No CRC check.** The check is commented out, so `verify:` is ignored.
///   **Fix:** the CRC-32 and ISIZE trailer is verified against the output.
/// - **A zero-bit loop.** An incomplete Huffman code makes it read a literal
///   while consuming no bits, forever. The output grows without bound, and in a
///   browser that runs on the main thread. **Fix:** inflation writes into an
///   output capped at the trailer's declared size, and a declared size no deflate
///   stream could produce is rejected before inflating.
/// - **A `RangeError` on truncation.** It runs off the end of a truncated stream.
///   **Fix:** that is mapped to [FormatException].
///
/// Every failure is a [FormatException], the type `dart:io` throws; for a
/// declared size over [kMaxUnpackedBytes] an [UnpackedTooLargeException], as on
/// the native arm.
///
/// archive's inflate also stops SILENTLY on an invalid block type or on
/// stored-block lengths that disagree, and reports success. Here, the first
/// block's header is validated before inflating, and the member must be
/// consumed exactly, so a block that stops early with data left over is
/// rejected. What remains is an invalid block that is the very last thing
/// before the trailer. It is accepted only if the output before it matches the
/// trailer's size and CRC-32, which is output the sender could equally have
/// encoded validly.
///
/// Known and accepted differences from `dart:io`, all on input no ARX client
/// produces (every one encodes a single member with its own gzip encoder):
/// `dart:io` also accepts zlib-wrapped input, concatenated members, trailing
/// bytes and the decoded prefix of a truncated stream; this arm rejects all
/// four.
Uint8List gzipDecodeBytes(Uint8List input) {
  final int bodyStart = _checkHeader(input);
  _checkFirstBlock(input, bodyStart);
  final ByteData trailer = ByteData.sublistView(input, input.length - 8);
  final int declaredCrc = trailer.getUint32(0, Endian.little);
  final int declaredSize = trailer.getUint32(4, Endian.little);
  if (declaredSize > input.length * _kMaxDeflateExpansion) {
    throw const FormatException('gzip declared size is implausible');
  }
  if (declaredSize > kMaxUnpackedBytes) throw const UnpackedTooLargeException();
  final _BoundedOutput output = _BoundedOutput(declaredSize);
  final InputMemoryStream stream = InputMemoryStream(input)..position = bodyStart;
  try {
    // The deflate data alone, not archive's gzip decoder: that one goes on with
    // whatever follows the first member.
    Inflate.stream(stream, output: output);
  } on RangeError {
    throw const FormatException('truncated gzip stream');
  }
  // The deflate data must end exactly where the 8-byte trailer begins: an
  // inflate that stopped early on a bad block leaves bytes behind.
  if (stream.position != input.length - 8) {
    throw const FormatException('gzip member does not end at the end of the input');
  }
  final Uint8List bytes = output.getBytes();
  if (bytes.length != declaredSize || getCrc32(bytes) != declaredCrc) {
    throw const FormatException('gzip CRC-32 or size mismatch');
  }
  return bytes;
}

/// RFC 1952 §2.3: ID1 ID2 CM, no reserved FLG bit, and — when FHCRC is set —
/// a header CRC-16 that matches, which is where zlib also rejects a header.
/// Returns where the deflate data starts.
int _checkHeader(Uint8List input) {
  // ID1 ID2 CM, and the 8-byte trailer: the smallest member is 18 bytes.
  if (input.length < 18 || input[0] != 0x1f || input[1] != 0x8b || input[2] != 8) {
    throw const FormatException('not a gzip (deflate) stream');
  }
  final int flags = input[3];
  if (flags & 0xe0 != 0) {
    throw const FormatException('gzip reserved header flags set');
  }
  try {
    int position = 10;
    if (flags & 0x04 != 0) {
      position += 2 + (input[position] | input[position + 1] << 8); // FEXTRA
    }
    for (final int zeroTerminated in <int>[0x08, 0x10]) {
      // FNAME, FCOMMENT
      if (flags & zeroTerminated != 0) {
        while (input[position] != 0) {
          position++;
        }
        position++;
      }
    }
    if (flags & 0x02 != 0) {
      if (getCrc32(Uint8List.sublistView(input, 0, position)) & 0xffff != (input[position] | input[position + 1] << 8)) {
        throw const FormatException('gzip header CRC mismatch');
      }
      position += 2;
    }
    if (position >= input.length - 8) {
      throw const FormatException('gzip member has no deflate data');
    }
    return position;
  } on RangeError {
    throw const FormatException('truncated gzip header');
  }
}

/// RFC 1951 §3.2.3–3.2.4 for the FIRST block, where archive stops silently and
/// reports success: a reserved block type (BTYPE 11), or a stored block whose
/// LEN is not the complement of NLEN. The first block starts on a byte
/// boundary, so a stored block's LEN/NLEN are the next four bytes.
void _checkFirstBlock(Uint8List input, int bodyStart) {
  final int blockType = (input[bodyStart] >> 1) & 0x3;
  if (blockType == 3) {
    throw const FormatException('invalid deflate block type');
  }
  if (blockType == 0) {
    final int lengths = bodyStart + 1;
    if (lengths + 4 > input.length - 8) {
      throw const FormatException('truncated stored block');
    }
    final int len = input[lengths] | input[lengths + 1] << 8;
    final int nlen = input[lengths + 2] | input[lengths + 3] << 8;
    if (len != (~nlen & 0xffff)) {
      throw const FormatException('invalid stored block lengths');
    }
  }
}

/// An [OutputMemoryStream] that refuses to grow past [_cap] — checked before
/// each write, so a runaway inflate fails without allocating what it asked for.
class _BoundedOutput extends OutputMemoryStream {
  _BoundedOutput(this._cap);

  final int _cap;

  void _admit(int count) {
    if (length + count > _cap) {
      throw const FormatException('gzip output exceeds its declared size');
    }
  }

  @override
  void writeByte(int value) {
    _admit(1);
    super.writeByte(value);
  }

  @override
  void writeBytes(List<int> bytes, {int? length}) {
    _admit(length ?? bytes.length);
    super.writeBytes(bytes, length: length);
  }

  @override
  void writeStream(InputStream stream) {
    _admit(stream.length);
    super.writeStream(stream);
  }
}
