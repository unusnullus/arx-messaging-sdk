import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;

import 'package:pipe_log/pipe_log.dart';
import '../store/signal_protocol_store.dart';
import 'rust_signal_engine.dart';
import 'session_crypto_mutex.dart';

/// Encrypts plaintext bytes for a recipient using their Signal session.
class SignalEncryptionService {
  final SignalProtocolStore _protocolStore;
  final LogFn? _onLog;
  final RustSignalEngine _engine = const RustSignalEngine();

  SignalEncryptionService({required SignalProtocolStore protocolStore, LogFn? onLog}) : _protocolStore = protocolStore, _onLog = onLog;

  /// Encrypts [plaintext] for [recipient] using the existing Signal session.
  ///
  /// Throws [NoSessionException] if no session exists for [recipient].
  ///
  /// S3 (comm-loss audit 2026-08-08) — serialized per peer with the inbound
  /// decrypt path via [sessionCryptoMutex] so a concurrent encode + decode for
  /// the same session cannot interleave their load→ratchet→store and clobber the
  /// ratchet. Session mutation and native decision APIs share this lock
  /// (AM-3210); prekey network fetch remains outside it.
  Future<Uint8List> encryptBytes(Uint8List plaintext, SignalProtocolAddress recipient) {
    return sessionCryptoMutex.run(
      recipient.getName(),
      () => runProtocolTransaction(_protocolStore, () => _encryptBytesLocked(plaintext, recipient)),
    );
  }

  Future<Uint8List> _encryptBytesLocked(Uint8List plaintext, SignalProtocolAddress recipient) async {
    final String recipientTag = '${recipient.getName()}:${recipient.getDeviceId()}';
    _onLog?.call(LogLevel.debug, 'encryptBytes: start recipient=$recipientTag plaintextBytes=${plaintext.length}');

    final bool sessionExists = await _protocolStore.containsSession(recipient);

    if (!sessionExists) {
      _onLog?.call(LogLevel.warn, 'encryptBytes: no session for $recipientTag');
      throw NoSessionException('No session for $recipientTag');
    }

    try {
      final SignalCiphertext ciphertext = await _engine.encrypt(_protocolStore, recipient, plaintext);
      _onLog?.call(
        LogLevel.debug,
        'encryptBytes: success recipient=$recipientTag plaintextBytes=${plaintext.length} '
        'cipherBytes=${ciphertext.bytes.length} preKey=${ciphertext.isPreKey} version=${ciphertext.messageVersion}',
      );
      return ciphertext.bytes;
    } catch (e) {
      _onLog?.call(LogLevel.warn, 'encryptBytes: encrypt failed recipient=$recipientTag error=$e');
      rethrow;
    }
  }

  /// Returns true if a session exists for [address].
  Future<bool> hasSession(SignalProtocolAddress address) => _protocolStore.containsSession(address);
}
