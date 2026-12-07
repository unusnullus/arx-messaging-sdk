import 'dart:typed_data';

import 'package:protobuf/protobuf.dart' show CodedBufferReader;

/// The three protobuf layouts the key stores persist (`IdentityKeyPairStructure`,
/// `PreKeyRecordStructure`, `SignedPreKeyRecordStructure`, from libsignal's
/// `LocalStorageProtocol.proto`), read and written without generated classes.
/// The bytes are the ones `libsignal_protocol_dart` 0.7.4 and libsignal (Rust)
/// write: fields in number order, a field written only when set, varint ids,
/// length-delimited keys, little-endian fixed64 timestamps.
///
/// Parsing is by the protobuf wire format, so a malformed buffer throws the
/// same `InvalidProtocolBufferException` the generated classes threw.
const int _wireVarint = 0;
const int _wireLengthDelimited = 2;
const int _wireFixed64 = 1;

/// Accumulates the fields of one message. Repeated fields: the last one wins,
/// as in a generated message. Unknown fields are skipped.
class ProtoFields {
  ProtoFields._(this._bytes, this._ints, this._fixed64);

  final Map<int, Uint8List> _bytes;
  final Map<int, int> _ints;
  final Map<int, BigInt> _fixed64;

  /// [bytesFields], [varintFields] and [fixed64Fields] name the field numbers
  /// to collect.
  static ProtoFields parse(
    Uint8List buffer, {
    Set<int> bytesFields = const <int>{},
    Set<int> varintFields = const <int>{},
    Set<int> fixed64Fields = const <int>{},
  }) {
    final Map<int, Uint8List> bytes = <int, Uint8List>{};
    final Map<int, int> ints = <int, int>{};
    final Map<int, BigInt> fixed64 = <int, BigInt>{};
    final CodedBufferReader reader = CodedBufferReader(buffer);
    while (true) {
      final int tag = reader.readTag();
      if (tag == 0) break;
      final int number = tag >> 3;
      final int wire = tag & 7;
      if (wire == _wireLengthDelimited && bytesFields.contains(number)) {
        bytes[number] = reader.readBytes();
      } else if (wire == _wireVarint && varintFields.contains(number)) {
        ints[number] = reader.readUint32();
      } else if (wire == _wireFixed64 && fixed64Fields.contains(number)) {
        fixed64[number] = BigInt.parse(reader.readFixed64().toStringUnsigned());
      } else {
        reader.skipField(tag);
      }
    }
    return ProtoFields._(bytes, ints, fixed64);
  }

  Uint8List bytes(int number) => _bytes[number] ?? Uint8List(0);

  int varint(int number) => _ints[number] ?? 0;

  BigInt fixed64(int number) => _fixed64[number] ?? BigInt.zero;
}

/// Writes fields in the order they are called (call in field-number order).
class ProtoWriter {
  final BytesBuilder _out = BytesBuilder(copy: false);

  void writeUint32(int number, int value) {
    _tag(number, _wireVarint);
    _varint(value & 0xFFFFFFFF);
  }

  void writeBytes(int number, List<int> value) {
    _tag(number, _wireLengthDelimited);
    _varint(value.length);
    _out.add(value);
  }

  /// [value] is the unsigned 64-bit pattern.
  void writeFixed64(int number, BigInt value) {
    _tag(number, _wireFixed64);
    final BigInt unsigned = value.toUnsigned(64);
    final Uint8List le = Uint8List(8);
    for (int i = 0; i < 8; i++) {
      le[i] = ((unsigned >> (8 * i)) & BigInt.from(0xFF)).toInt();
    }
    _out.add(le);
  }

  Uint8List toBytes() => _out.toBytes();

  void _tag(int number, int wire) => _varint((number << 3) | wire);

  void _varint(int value) {
    int v = value;
    while (v > 0x7F) {
      _out.addByte((v & 0x7F) | 0x80);
      v >>= 7;
    }
    _out.addByte(v);
  }
}
