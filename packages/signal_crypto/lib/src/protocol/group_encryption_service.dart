import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';
import 'package:pipe_log/pipe_log.dart';

import '../store/signal_sender_key_store.dart';

/// Encrypts plaintext for a group using this device's own Sender Key.
///
/// A single [GroupCipher.encrypt] call produces ONE ciphertext for the whole
/// group — O(1) regardless of member count. This is the opposite of the
/// pairwise [SignalEncryptionService], which encrypts once per recipient
/// device. The same blob is later fanned out to every member device by the
/// delivery layer (PRD-154 §4).
class GroupEncryptionService {
  final SignalSenderKeyStore _senderKeyStore;
  final LogFn? _onLog;

  GroupEncryptionService({required SignalSenderKeyStore senderKeyStore, LogFn? onLog}) : _senderKeyStore = senderKeyStore, _onLog = onLog;

  /// Encrypts [plaintext] for the group identified by [senderKeyName]
  /// (group id + this device's own address).
  ///
  /// Requires this device's Sender Key to already exist — create it first via
  /// `SkdmService.createDistributionMessage`. Throws [NoSessionException] when
  /// no Sender Key has been generated for the group yet.
  Future<Uint8List> encryptBytes(Uint8List plaintext, SenderKeyName senderKeyName) async {
    final String tag = senderKeyName.serialize();
    _onLog?.call(LogLevel.debug, 'GroupEncryptionService.encryptBytes: start senderKey=$tag plaintextBytes=${plaintext.length}');

    final GroupCipher cipher = GroupCipher(_senderKeyStore, senderKeyName);
    try {
      final Uint8List ciphertext = await cipher.encrypt(plaintext);
      _onLog?.call(
        LogLevel.debug,
        'GroupEncryptionService.encryptBytes: success senderKey=$tag plaintextBytes=${plaintext.length} cipherBytes=${ciphertext.length}',
      );
      return ciphertext;
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'GroupEncryptionService.encryptBytes: failed senderKey=$tag error=$e');
      rethrow;
    }
  }
}
