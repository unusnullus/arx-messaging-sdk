import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

import '../store/signal_sender_key_store.dart';

/// A [SignalSenderKeyStore] that proxies reads to an underlying real store and
/// absorbs every write into an in-memory overlay.
///
/// Discarding the instance discards all buffered writes; the underlying store
/// is unchanged. This is the sender-key analogue of `BufferingProtocolStore`.
///
/// Used by the notification / NSE preview decode: decrypting a Sender-Key group
/// message advances the sender's key chain (GroupCipher consumes the message
/// key and persists the advanced record). If the preview persisted that, the
/// main app could no longer decrypt the SAME message — the chat message would
/// be lost. Wrapping the real store in this overlay keeps the preview decode
/// read-only.
class BufferingSenderKeyStore extends SignalSenderKeyStore {
  final SignalSenderKeyStore _underlying;

  final Map<String, SenderKeyRecord> _overlay = <String, SenderKeyRecord>{};
  final Set<String> _deleted = <String>{};

  BufferingSenderKeyStore(this._underlying);

  String _key(SenderKeyName senderKeyName) => senderKeyName.serialize();

  @override
  Future<SenderKeyRecord> loadSenderKey(SenderKeyName senderKeyName) async {
    final String key = _key(senderKeyName);
    final SenderKeyRecord? buffered = _overlay[key];
    if (buffered != null) {
      return buffered;
    }
    if (_deleted.contains(key)) {
      return SenderKeyRecord();
    }
    return _underlying.loadSenderKey(senderKeyName);
  }

  @override
  Future<void> storeSenderKey(SenderKeyName senderKeyName, SenderKeyRecord record) async {
    final String key = _key(senderKeyName);
    _deleted.remove(key);
    _overlay[key] = record;
  }

  @override
  Future<bool> containsSenderKey(SenderKeyName senderKeyName) async {
    final String key = _key(senderKeyName);
    if (_overlay.containsKey(key)) {
      return true;
    }
    if (_deleted.contains(key)) {
      return false;
    }
    return _underlying.containsSenderKey(senderKeyName);
  }

  @override
  Future<void> deleteSenderKey(SenderKeyName senderKeyName) async {
    final String key = _key(senderKeyName);
    _overlay.remove(key);
    _deleted.add(key);
  }
}
