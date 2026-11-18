import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/testing.dart';
import 'package:test/test.dart';

import 'signal_test_helper.dart';

void main() {
  group('SignalEncryptionService', () {
    test('encrypt bytes with valid session produces ciphertext', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalEncryptionService service = SignalEncryptionService(protocolStore: pair.aliceStore);

      final Uint8List plaintext = Uint8List.fromList(utf8.encode('hello bob'));
      final Uint8List ciphertext = await service.encryptBytes(plaintext, pair.bobAddress);

      expect(ciphertext, isNotEmpty);
      expect(ciphertext, isNot(equals(plaintext)));
    });

    test('encrypt bytes with no session throws', () async {
      final InMemoryProtocolStore store = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );
      final SignalEncryptionService service = SignalEncryptionService(protocolStore: store);
      const SignalProtocolAddress unknown = SignalProtocolAddress('unknown', kSignalDeviceId);

      expect(() => service.encryptBytes(Uint8List.fromList(<int>[1, 2, 3]), unknown), throwsA(isA<NoSessionException>()));
    });

    test('encrypted output differs from input', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalEncryptionService service = SignalEncryptionService(protocolStore: pair.aliceStore);

      final Uint8List plaintext = Uint8List.fromList(utf8.encode('secret message'));
      final Uint8List ciphertext = await service.encryptBytes(plaintext, pair.bobAddress);

      expect(ciphertext, isNot(equals(plaintext)));
    });

    test('encrypt different plaintexts produces different ciphertexts', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalEncryptionService service = SignalEncryptionService(protocolStore: pair.aliceStore);

      final Uint8List ct1 = await service.encryptBytes(Uint8List.fromList(utf8.encode('message one')), pair.bobAddress);
      final Uint8List ct2 = await service.encryptBytes(Uint8List.fromList(utf8.encode('message two')), pair.bobAddress);

      expect(ct1, isNot(equals(ct2)));
    });

    test('hasSession returns true after session is built', () async {
      final SignalSessionPair pair = await createSessionPair();
      final SignalEncryptionService service = SignalEncryptionService(protocolStore: pair.aliceStore);

      final bool result = await service.hasSession(pair.bobAddress);
      expect(result, isTrue);
    });

    test('hasSession returns false when no session exists', () async {
      final InMemoryProtocolStore store = InMemoryProtocolStore(
        identityKeyPair: generateIdentityKeyPair(),
        localAddressId: generateRegistrationId(false),
      );
      final SignalEncryptionService service = SignalEncryptionService(protocolStore: store);
      const SignalProtocolAddress unknown = SignalProtocolAddress('nobody', kSignalDeviceId);

      final bool result = await service.hasSession(unknown);
      expect(result, isFalse);
    });
  });
}
