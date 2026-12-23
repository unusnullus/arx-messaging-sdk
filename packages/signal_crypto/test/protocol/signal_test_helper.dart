import 'dart:typed_data';

import 'package:fixnum/fixnum.dart';
import 'package:signal_crypto/signal_crypto.dart';
import 'package:signal_crypto/testing.dart';

/// A pair of protocol stores with an established Signal session between them.
class SignalSessionPair {
  final InMemoryProtocolStore aliceStore;
  final InMemoryProtocolStore bobStore;
  final SignalProtocolAddress aliceAddress;
  final SignalProtocolAddress bobAddress;

  SignalSessionPair({required this.aliceStore, required this.bobStore, required this.aliceAddress, required this.bobAddress});
}

/// Builds two [InMemoryProtocolStore] instances and establishes a Signal
/// session from Alice to Bob (Alice processes Bob's pre-key bundle).
///
/// After this call, Alice can encrypt for Bob and Bob can decrypt from Alice.
/// Bob's first reply will establish the reverse session automatically.
Future<SignalSessionPair> createSessionPair() async {
  await RustSignalEngine.ensureInitialized();
  const SignalProtocolAddress aliceAddress = SignalProtocolAddress('alice', kSignalDeviceId);
  const SignalProtocolAddress bobAddress = SignalProtocolAddress('bob', kSignalDeviceId);

  final IdentityKeyPair aliceIdentity = generateIdentityKeyPair();
  final IdentityKeyPair bobIdentity = generateIdentityKeyPair();

  final int aliceRegId = generateRegistrationId(false);
  final int bobRegId = generateRegistrationId(false);

  final InMemoryProtocolStore aliceStore = InMemoryProtocolStore(identityKeyPair: aliceIdentity, localAddressId: aliceRegId);

  final InMemoryProtocolStore bobStore = InMemoryProtocolStore(identityKeyPair: bobIdentity, localAddressId: bobRegId);

  final ECKeyPair bobPreKeyPair = Curve.generateKeyPair();
  final ECKeyPair bobSignedPreKeyPair = Curve.generateKeyPair();
  final Uint8List bobSignedPreKeySignature = Curve.calculateSignature(
    bobIdentity.getPrivateKey(),
    bobSignedPreKeyPair.publicKey.serialize(),
  );

  const int bobPreKeyId = 31337;
  const int bobSignedPreKeyId = 22;

  final PreKeyBundle bobPreKeyBundle = withKyberPreKey(
    PreKeyBundle(
      bobRegId,
      kSignalDeviceId,
      bobPreKeyId,
      bobPreKeyPair.publicKey,
      bobSignedPreKeyId,
      bobSignedPreKeyPair.publicKey,
      bobSignedPreKeySignature,
      bobIdentity.getPublicKey(),
    ),
    await publishKyberPreKey(bobStore),
  );

  await bobStore.storePreKey(bobPreKeyId, PreKeyRecord(bobPreKeyId, bobPreKeyPair));
  await bobStore.storeSignedPreKey(
    bobSignedPreKeyId,
    SignedPreKeyRecord(bobSignedPreKeyId, Int64(DateTime.now().millisecondsSinceEpoch), bobSignedPreKeyPair, bobSignedPreKeySignature),
  );

  // Built by the production engine. A session the Dart libsignal client starts
  // records no creation time, and Rust libsignal will not encrypt on such a
  // session until the peer has answered (see SignalSessionInfo.canEncrypt).
  await const RustSignalEngine().processPreKeyBundle(aliceStore, bobAddress, bobPreKeyBundle);

  return SignalSessionPair(aliceStore: aliceStore, bobStore: bobStore, aliceAddress: aliceAddress, bobAddress: bobAddress);
}
