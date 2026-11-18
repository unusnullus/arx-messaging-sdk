import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

/// Abstract sender-key store that wraps [SenderKeyStore] from libsignal.
///
/// Backs group messaging (Sender Keys, PRD-154): every `(group, sender@device)`
/// pair owns a forward-ratcheting [SenderKeyRecord], addressed by
/// [SenderKeyName]. The libsignal contract only exposes store/load; this
/// interface adds [containsSenderKey] / [deleteSenderKey] for the distribution
/// lifecycle (idempotent "already distributed?" checks and local teardown /
/// key rotation).
abstract class SignalSenderKeyStore extends SenderKeyStore {
  @override
  Future<void> storeSenderKey(SenderKeyName senderKeyName, SenderKeyRecord record);

  @override
  Future<SenderKeyRecord> loadSenderKey(SenderKeyName senderKeyName);

  /// Whether a sender-key record is already stored for [senderKeyName].
  Future<bool> containsSenderKey(SenderKeyName senderKeyName);

  /// Removes the sender-key record for [senderKeyName], if present.
  Future<void> deleteSenderKey(SenderKeyName senderKeyName);
}
