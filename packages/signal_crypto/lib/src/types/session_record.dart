import 'dart:typed_data';

import 'package:protobuf/protobuf.dart' show CodedBufferReader;

import 'curve.dart';
import 'ec_keys.dart';
import 'identity_key.dart';
import 'protobuf_lite.dart';

/// A stored session, held as the bytes libsignal serialized (`RecordStructure`).
///
/// The Rust engine reads and writes these bytes, including state (Kyber keys,
/// the SPQR ratchet) that the Dart library never modelled, so the record is
/// opaque here: [serialize] returns exactly what [SessionRecord.fromSerialized]
/// was given. [sessionState] and [previousSessionStates] are read-only views of
/// the few fields host code checks (the identities a session is bound to, and
/// its sending chain); nothing here changes the record.
class SessionRecord {
  /// A record with no session yet; it serializes to no bytes.
  SessionRecord() : _bytes = Uint8List(0), _fresh = true;

  SessionRecord.fromSerialized(Uint8List serialized)
    : _bytes = Uint8List.fromList(serialized),
      _fresh = false;

  final Uint8List _bytes;
  final bool _fresh;

  /// True for a record created by [SessionRecord.new], not read from storage.
  bool isFresh() => _fresh;

  Uint8List serialize() => Uint8List.fromList(_bytes);

  /// The current session (`RecordStructure.currentSession`, field 1). Empty
  /// for a fresh record or one with no current session.
  SessionState get sessionState => SessionState._(_record.current);

  /// The archived sessions (`RecordStructure.previousSessions`, field 2).
  List<SessionState> get previousSessionStates => <SessionState>[
    for (final Uint8List s in _record.previous) SessionState._(s),
  ];

  ({Uint8List current, List<Uint8List> previous}) get _record {
    Uint8List current = Uint8List(0);
    final List<Uint8List> previous = <Uint8List>[];
    if (_bytes.isNotEmpty) {
      final CodedBufferReader reader = CodedBufferReader(_bytes);
      while (true) {
        final int tag = reader.readTag();
        if (tag == 0) break;
        if (tag == (1 << 3 | 2)) {
          current = reader.readBytes();
        } else if (tag == (2 << 3 | 2)) {
          previous.add(reader.readBytes());
        } else {
          reader.skipField(tag);
        }
      }
    }
    return (current: current, previous: previous);
  }
}

/// A read-only view of one `SessionStructure` (libsignal's
/// `LocalStorageProtocol.proto`), with the accessor names of the Dart
/// libsignal client 0.7.4 class it replaces.
class SessionState {
  SessionState._(Uint8List bytes)
    : _fields = ProtoFields.parse(
        bytes,
        bytesFields: const <int>{_localIdentity, _remoteIdentity, _senderChain, _pendingPreKey},
      ),
      _hasSenderChain = _hasField(bytes, _senderChain);

  static const int _localIdentity = 2;
  static const int _remoteIdentity = 3;
  static const int _senderChain = 6;
  static const int _pendingPreKey = 9;

  final ProtoFields _fields;
  final bool _hasSenderChain;

  /// This device's identity key. Throws [InvalidKeyException] when the state
  /// has none (an empty state).
  IdentityKey getLocalIdentityKey() =>
      IdentityKey.fromBytes(_fields.bytes(_localIdentity), 0);

  /// The peer's identity key, or null when the state has none.
  IdentityKey? getRemoteIdentityKey() {
    final Uint8List bytes = _fields.bytes(_remoteIdentity);
    return bytes.isEmpty ? null : IdentityKey.fromBytes(bytes, 0);
  }

  bool hasSenderChain() => _hasSenderChain;

  /// What this device started the session with, while the peer never answered on it; otherwise empty. Writing on the
  /// session does not change it.
  Uint8List get unansweredStart => _fields.bytes(_pendingPreKey);

  /// The sending chain's ratchet public key (`Chain.senderRatchetKey`).
  ECPublicKey getSenderRatchetKey() => Curve.decodePoint(
    ProtoFields.parse(
      _fields.bytes(_senderChain),
      bytesFields: const <int>{1},
    ).bytes(1),
    0,
  );

  /// The sending chain's key (`Chain.chainKey`): its index and key bytes.
  SenderChainKey getSenderChainKey() {
    final Uint8List chainKey = ProtoFields.parse(
      _fields.bytes(_senderChain),
      bytesFields: const <int>{3},
    ).bytes(3);
    final ProtoFields fields = ProtoFields.parse(
      chainKey,
      bytesFields: const <int>{2},
      varintFields: const <int>{1},
    );
    return SenderChainKey._(fields.varint(1), fields.bytes(2));
  }

  static bool _hasField(Uint8List bytes, int number) {
    if (bytes.isEmpty) return false;
    final CodedBufferReader reader = CodedBufferReader(bytes);
    while (true) {
      final int tag = reader.readTag();
      if (tag == 0) return false;
      if (tag >> 3 == number) return true;
      reader.skipField(tag);
    }
  }
}

/// The index and key of a session's sending chain.
class SenderChainKey {
  SenderChainKey._(this.index, this.key);

  final int index;
  final Uint8List key;
}
