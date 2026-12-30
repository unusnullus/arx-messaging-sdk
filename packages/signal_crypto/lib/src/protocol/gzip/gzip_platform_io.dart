import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'unpack_limit.dart';

/// Compresses [input] with `dart:io`'s gzip.
Uint8List gzipEncodeBytes(Uint8List input) => Uint8List.fromList(gzip.encode(input));

/// Decompresses gzip [input] with `dart:io`'s gzip, piece by piece. Stops with
/// an [UnpackedTooLargeException] at the piece that goes over [kMaxUnpackedBytes].
Uint8List gzipDecodeBytes(Uint8List input) {
  final _LimitedOutput output = _LimitedOutput();
  gzip.decoder.startChunkedConversion(output)
    ..add(input)
    ..close();
  return output.takeBytes();
}

class _LimitedOutput extends ByteConversionSink {
  final BytesBuilder _bytes = BytesBuilder(copy: false);

  @override
  void add(List<int> chunk) {
    if (_bytes.length + chunk.length > kMaxUnpackedBytes) throw const UnpackedTooLargeException();
    _bytes.add(chunk);
  }

  @override
  void close() {}

  Uint8List takeBytes() => _bytes.takeBytes();
}
