import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart';

/// A scripted 1:1 peer for tests, on the production Rust engine. It takes the
/// place of the Dart `SessionCipher` / `SessionBuilder` the tests used to craft
/// the other side of a conversation (AM-1809): the same call shapes, so a test
/// builds ciphertexts, delivers them, tampers with their bytes and replies.

/// What an encrypt produced: the wire bytes and which message type they are.
abstract class CiphertextMessage {
  /// libsignal's `CiphertextMessage::WHISPER_TYPE`.
  static const int whisperType = 2;

  /// libsignal's `CiphertextMessage::PREKEY_TYPE`.
  static const int prekeyType = 3;

  Uint8List serialize();

  int getType();
}

/// A `PreKeySignalMessage`: the first message of a session, until answered.
class PreKeySignalMessage extends CiphertextMessage {
  PreKeySignalMessage(Uint8List bytes) : _bytes = Uint8List.fromList(bytes);

  final Uint8List _bytes;

  @override
  Uint8List serialize() => Uint8List.fromList(_bytes);

  @override
  int getType() => CiphertextMessage.prekeyType;
}

/// A whisper `SignalMessage`.
class SignalMessage extends CiphertextMessage {
  SignalMessage.fromSerialized(Uint8List bytes) : _bytes = Uint8List.fromList(bytes);

  final Uint8List _bytes;

  @override
  Uint8List serialize() => Uint8List.fromList(_bytes);

  @override
  int getType() => CiphertextMessage.whisperType;
}

/// Encrypts to and decrypts from [remote] against [store]. The unused
/// arguments keep the old positional shape (`SessionCipher(sessions,
/// preKeys, signedPreKeys, identities, remote)`).
class SessionCipher {
  SessionCipher(SignalProtocolStore store, Object? preKeys, Object? signedPreKeys, Object? identities, SignalProtocolAddress remote)
    : _store = store,
      _remote = remote;

  final SignalProtocolStore _store;
  final SignalProtocolAddress _remote;
  final RustSignalEngine _engine = const RustSignalEngine();

  Future<CiphertextMessage> encrypt(Uint8List plaintext) async {
    final SignalCiphertext out = await _engine.encrypt(_store, _remote, plaintext);
    return out.isPreKey ? PreKeySignalMessage(out.bytes) : SignalMessage.fromSerialized(out.bytes);
  }

  Future<Uint8List> decrypt(PreKeySignalMessage message) => _decrypt(message.serialize());

  Future<Uint8List> decryptFromSignal(SignalMessage message) => _decrypt(message.serialize());

  Future<Uint8List> _decrypt(Uint8List bytes) async => _engine.decrypt(_store, _remote, await _engine.inspect(bytes), bytes);
}

/// Starts a session with [remote] from a bundle.
class SessionBuilder {
  SessionBuilder(SignalProtocolStore store, Object? preKeys, Object? signedPreKeys, Object? identities, SignalProtocolAddress remote)
    : _store = store,
      _remote = remote;

  final SignalProtocolStore _store;
  final SignalProtocolAddress _remote;

  Future<void> processPreKeyBundle(PreKeyBundle bundle) => const RustSignalEngine().processPreKeyBundle(_store, _remote, bundle);
}
