import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_types.dart';

class EcPublicKeyDecoder {
  const EcPublicKeyDecoder();

  static const int _byteOffset = 0;

  ECPublicKey decodeFromBase64(String base64Key) {
    final Uint8List bytes = base64Decode(base64Key);
    return Curve.decodePoint(bytes, _byteOffset);
  }

  ECPublicKey decodeFromBytes(Uint8List bytes) => Curve.decodePoint(bytes, _byteOffset);
}
