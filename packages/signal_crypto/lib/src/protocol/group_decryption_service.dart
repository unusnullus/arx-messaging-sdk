import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';
import 'package:pipe_log/pipe_log.dart';

import '../store/signal_sender_key_store.dart';

/// Decrypts a group message using the sender's Sender Key.
///
/// Unlike the pairwise [SignalDecryptionService], group decryption has no
/// PreKey fallback, no identity rotation, and no session regeneration — the
/// sender's key is established once via an SKDM (`SkdmService`) and the message
/// ratchets forward deterministically. The caller must have already processed
/// the sender's distribution message.
class GroupDecryptionService {
  final SignalSenderKeyStore _senderKeyStore;
  final LogFn? _onLog;

  GroupDecryptionService({required SignalSenderKeyStore senderKeyStore, LogFn? onLog}) : _senderKeyStore = senderKeyStore, _onLog = onLog;

  /// Decrypts [ciphertext] sent by the device identified by [senderKeyName]
  /// (group id + the sender's address).
  ///
  /// Throws [NoSessionException] when the sender's Sender Key has not been
  /// distributed/processed yet, [DuplicateMessageException] for a replayed
  /// counter, or [InvalidMessageException] for a corrupt/too-far-future
  /// message.
  Future<Uint8List> decryptBytes(Uint8List ciphertext, SenderKeyName senderKeyName) async {
    final String tag = senderKeyName.serialize();
    _onLog?.call(LogLevel.debug, 'GroupDecryptionService.decryptBytes: start senderKey=$tag cipherBytes=${ciphertext.length}');

    final GroupCipher cipher = GroupCipher(_senderKeyStore, senderKeyName);
    try {
      final Uint8List plaintext = await cipher.decrypt(ciphertext);
      _onLog?.call(
        LogLevel.debug,
        'GroupDecryptionService.decryptBytes: success senderKey=$tag cipherBytes=${ciphertext.length} plaintextBytes=${plaintext.length}',
      );
      return plaintext;
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'GroupDecryptionService.decryptBytes: failed senderKey=$tag error=$e');
      rethrow;
    }
  }
}
