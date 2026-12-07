import 'dart:typed_data';

/// A stored session, held as the bytes libsignal serialized (`RecordStructure`).
///
/// The Rust engine reads and writes these bytes, including state (Kyber keys,
/// the SPQR ratchet) that the Dart library never modelled, so the record is
/// opaque here: [serialize] returns exactly what [SessionRecord.fromSerialized]
/// was given.
class SessionRecord {
  /// A record with no session yet; it serializes to no bytes.
  SessionRecord() : _bytes = Uint8List(0), _fresh = true;

  SessionRecord.fromSerialized(Uint8List serialized) : _bytes = Uint8List.fromList(serialized), _fresh = false;

  final Uint8List _bytes;
  final bool _fresh;

  /// True for a record created by [SessionRecord.new], not read from storage.
  bool isFresh() => _fresh;

  Uint8List serialize() => Uint8List.fromList(_bytes);
}
