import 'package:signal_crypto/signal_crypto_lifecycle.dart';
import 'package:test/test.dart';

import 'package:signal_secure_messenger/src/adapters/api_prekey_provider.dart';

void main() {
  group('ApiPreKeyProvider', () {
    test('delegates to injected fetch function', () async {
      const RemotePreKeyData expected = RemotePreKeyData(
        publicIdentityKey: 'id-key',
        publicSignedPreKey: 'spk',
        signedPreKeySignature: 'sig',
        signedPreKeyId: 5,
        publicOneTimePreKey: 'otpk',
        oneTimePreKeyId: 99,
      );

      final ApiPreKeyProvider provider = ApiPreKeyProvider(fetchRemotePreKeys: (String peerId) async => expected);

      final RemotePreKeyData result = await provider.fetchPreKeys('alice');
      expect(result.publicIdentityKey, equals('id-key'));
      expect(result.signedPreKeyId, equals(5));
      expect(result.publicOneTimePreKey, equals('otpk'));
    });

    test('passes peerId to fetch function', () async {
      String? receivedPeerId;

      final ApiPreKeyProvider provider = ApiPreKeyProvider(
        fetchRemotePreKeys: (String peerId) async {
          receivedPeerId = peerId;
          return const RemotePreKeyData(publicIdentityKey: 'k', publicSignedPreKey: 'k', signedPreKeySignature: 'k', signedPreKeyId: 1);
        },
      );

      await provider.fetchPreKeys('bob-42');
      expect(receivedPeerId, equals('bob-42'));
    });

    test('propagates fetch errors', () async {
      final ApiPreKeyProvider provider = ApiPreKeyProvider(
        fetchRemotePreKeys: (String peerId) async {
          throw Exception('server 500');
        },
      );

      await expectLater(provider.fetchPreKeys('carol'), throwsException);
    });
  });
}
