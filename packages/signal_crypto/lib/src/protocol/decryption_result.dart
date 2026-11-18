import 'dart:typed_data';

/// Result of a Signal Protocol decryption operation.
class DecryptionResult {
  final Uint8List bytes;
  final bool sessionRegenerated;
  final String senderRegistrationId;

  DecryptionResult({required this.bytes, required this.sessionRegenerated, required this.senderRegistrationId});
}
