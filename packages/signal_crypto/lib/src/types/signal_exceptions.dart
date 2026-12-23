import 'identity_key.dart';
import 'signal_protocol_address.dart';

/// Exceptions the stores, the codec and the engine throw or classify. They keep
/// the names, constructors and `toString` text of the Dart libsignal client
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

/// AM-5076 — a new session was asked for without a Kyber prekey: the peer's
/// bundle has none, or its first message is a classical one. The peer
/// cannot start a post-quantum session until it updates its app and publishes
/// Kyber prekeys. Nothing was written and no local prekey was consumed, and the
/// identity verifier was not asked. Established sessions are not affected.
class MissingKyberPreKeyException implements Exception {
  MissingKyberPreKeyException(this.address);

  final SignalProtocolAddress address;

  @override
  String toString() => 'MissingKyberPreKeyException - no Kyber prekey for a new session';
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
