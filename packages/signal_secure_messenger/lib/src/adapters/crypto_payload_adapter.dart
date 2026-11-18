import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto_codec.dart';

/// Bridges [SignalCodec.encryptRawBytes] to the [SecureMessenger] contract.
///
/// Provides raw byte-level Signal Protocol encryption with automatic
/// session establishment. Used by the app's [EncryptedPayloadBuilder]
/// for call offers and outgoing batch payloads.
class CryptoPayloadAdapter {
  final SignalCodec _codec;

  CryptoPayloadAdapter({required SignalCodec codec}) : _codec = codec;

  Future<Uint8List> encryptPayload(String peerId, Uint8List plaintext) => _codec.encryptRawBytes(plaintext, recipientId: peerId);

  Future<Uint8List> decryptPayload(String senderId, Uint8List ciphertext) => _codec.decryptRawBytes(ciphertext, senderId: senderId);

  /// Group-encodes [payload] ONCE for [groupId] (PRD-154): JSON → gzip →
  /// group-encrypt → groupId frame → base64. The returned blob is delivered
  /// unchanged to every member.
  Future<String> encodeGroupMessage(Map<String, dynamic> payload, {required String groupId, required String selfId}) =>
      _codec.encodeGroup(payload, groupId: groupId, selfId: selfId);
}
