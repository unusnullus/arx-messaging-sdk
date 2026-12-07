import 'identity_key.dart';

/// Exceptions the stores, the codec and the engine throw or classify. They keep
/// the names, constructors and `toString` text of the `libsignal_protocol_dart`
/// 0.7.4 classes they replace (AM-1809), so a `catch` clause only changes its
/// import.

class DuplicateMessageException implements Exception {
  DuplicateMessageException(this.detailMessage);

  final String detailMessage;

  @override
  String toString() => 'DuplicateMessageException - $detailMessage';
}

class InvalidKeyException implements Exception {
  InvalidKeyException(this.detailMessage);

  final String detailMessage;

  @override
  String toString() => 'InvalidKeyException - $detailMessage';
}

class InvalidKeyIdException implements Exception {
  InvalidKeyIdException(this.detailMessage);

  final String detailMessage;

  @override
  String toString() => 'InvalidKeyIdException - $detailMessage';
}

class InvalidMacException implements Exception {
  InvalidMacException(this.detailMessage);

  final String detailMessage;

  @override
  String toString() => 'InvalidMacException - $detailMessage';
}

class InvalidMessageException implements Exception {
  InvalidMessageException(this.detailMessage);

  final String detailMessage;

  @override
  String toString() => 'InvalidMessageException - $detailMessage';
}

class LegacyMessageException implements Exception {
  LegacyMessageException(this.detailMessage);

  final String detailMessage;

  @override
  String toString() => 'LegacyMessageException - $detailMessage';
}

class NoSessionException implements Exception {
  NoSessionException(this.detailMessage);

  final String detailMessage;

  @override
  String toString() => 'NoSessionException - $detailMessage';
}

/// The peer's identity key is not the one pinned for it. [key] is the key the
/// peer presented, when there is one.
class UntrustedIdentityException implements Exception {
  UntrustedIdentityException(this.name, this.key);

  final String name;
  final IdentityKey? key;
}
