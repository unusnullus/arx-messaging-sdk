import 'dart:io';
import 'dart:typed_data';

/// Compresses [input] with `dart:io`'s gzip.
Uint8List gzipEncodeBytes(Uint8List input) => Uint8List.fromList(gzip.encode(input));

/// Decompresses gzip [input] with `dart:io`'s gzip.
Uint8List gzipDecodeBytes(Uint8List input) => Uint8List.fromList(gzip.decode(input));
