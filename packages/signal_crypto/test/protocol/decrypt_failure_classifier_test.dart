import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
// ignore: implementation_imports
import 'package:libsignal_protocol_dart/src/invalid_message_exception.dart';
import 'package:protobuf/protobuf.dart' show InvalidProtocolBufferException;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

void main() {
  group('classifyDecryptFailure (PRD-235 IT-0)', () {
    test('DuplicateMessageException → duplicate (benign replay, never destructive)', () {
      expect(classifyDecryptFailure(DuplicateMessageException('replay')), DecryptFailureKind.duplicate);
    });

    test('InvalidKeyIdException → missingPreKey (one-time prekey consumed)', () {
      expect(classifyDecryptFailure(InvalidKeyIdException('PreKey not found')), DecryptFailureKind.missingPreKey);
    });

    test('UntrustedIdentityException → untrustedIdentity', () {
      final UntrustedIdentityException error = UntrustedIdentityException('peer', generateIdentityKeyPair().getPublicKey());
      expect(classifyDecryptFailure(error), DecryptFailureKind.untrustedIdentity);
    });

    test('InvalidProtocolBufferException → malformed (the bare-address 79% case)', () {
      // Root cause 1: a whisper SignalMessage parsed as a PreKeySignalMessage
      // surfaces as this exact protobuf error — the session is intact, so it is
      // retryable under the correct device address (IT-2), not a reset.
      expect(classifyDecryptFailure(InvalidProtocolBufferException.invalidTag()), DecryptFailureKind.malformed);
    });

    test('NoSessionException → noSession', () {
      expect(classifyDecryptFailure(NoSessionException('no session')), DecryptFailureKind.noSession);
    });

    test('InvalidMessageException (Bad Mac / no valid sessions) → noSession', () {
      expect(classifyDecryptFailure(InvalidMessageException('Bad Mac!')), DecryptFailureKind.noSession);
    });

    test('RatchetDesyncException → ratchetDesync (PRD-235D IT-0 — session present, dead ratchet)', () {
      // Raised by the decrypt service when a SignalMessage MAC-fails against a
      // present session AND the PreKey fallback also fails: quarantine, not the
      // retryable `malformed` the fallback protobuf error would otherwise yield.
      expect(
        classifyDecryptFailure(const RatchetDesyncException(cause: 'invalid tag (zero)', reason: 'Bad Mac!')),
        DecryptFailureKind.ratchetDesync,
      );
    });

    test('LostSessionException → lostSession, not the malformed its protobuf cause would give (AM-968)', () {
      expect(
        classifyDecryptFailure(LostSessionException(cause: InvalidProtocolBufferException.invalidTag(), reason: 'no stored session')),
        DecryptFailureKind.lostSession,
      );
    });

    test('unknown error types → other', () {
      expect(classifyDecryptFailure(StateError('boom')), DecryptFailureKind.other);
      expect(classifyDecryptFailure(Exception('boom')), DecryptFailureKind.other);
      expect(classifyDecryptFailure(ArgumentError('boom')), DecryptFailureKind.other);
    });
  });
}
