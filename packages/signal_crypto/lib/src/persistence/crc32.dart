import 'dart:convert';
import 'dart:typed_data';

/// Minimal CRC32 implementation (IEEE 802.3 polynomial 0xEDB88320).
///
/// Compatible with the `Crc32` class from `package:archive` used in the
/// app-layer `SignalProtocolAddressParser`.
int crc32(Uint8List data) {
  int crc = 0xFFFFFFFF;
  for (int i = 0; i < data.length; i++) {
    crc ^= data[i];
    for (int j = 0; j < 8; j++) {
      if ((crc & 1) != 0) {
        crc = (crc >>> 1) ^ 0xEDB88320;
      } else {
        crc = crc >>> 1;
      }
    }
  }
  return crc ^ 0xFFFFFFFF;
}

/// Computes CRC32 of a UTF-8 encoded string.
///
/// Equivalent to:
/// ```dart
/// final Crc32 crc = Crc32();
/// crc.add(utf8.encode(input));
/// return crc.hash;
/// ```
int crc32String(String input) {
  return crc32(Uint8List.fromList(utf8.encode(input)));
}
