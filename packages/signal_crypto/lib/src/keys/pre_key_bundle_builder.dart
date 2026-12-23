import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_types.dart';

import 'package:pipe_log/pipe_log.dart';
import '../constants.dart';
import '../facade/models/remote_pre_key_data.dart';
import 'ec_public_key_decoder.dart';
import 'signal_pre_key_bundle.dart';

class PreKeyBundleBuilder {
  static const int _byteOffset = 0;

  final EcPublicKeyDecoder _ecPublicKeyDecoder;
  final LogFn? _onLog;

  /// [initiatePqxdh] has no effect (AM-5076): it switched sessions back to
  /// X3DH, which can no longer be started. It remains so that existing callers
  /// compile.
  PreKeyBundleBuilder({EcPublicKeyDecoder? ecPublicKeyDecoder, LogFn? onLog, bool Function()? initiatePqxdh})
    : _ecPublicKeyDecoder = ecPublicKeyDecoder ?? const EcPublicKeyDecoder(),
      _onLog = onLog;

  /// Builds a [PreKeyBundle] from [RemotePreKeyData] (opaque server response).
  ///
  /// When the server has exhausted one-time pre-keys
  /// ([data.publicOneTimePreKey] is null) the bundle is built without one
  /// (less forward secrecy for the first message, but valid). A bundle without
  /// a complete Kyber prekey is built too; starting a session from it is
  /// refused.
  SignalPreKeyBundle buildFromRemoteData({required String peerId, required RemotePreKeyData data}) {
    final bool hasOneTimeKey = data.publicOneTimePreKey != null;
    _onLog?.call(
      LogLevel.info,
      'PreKeyBundleBuilder.buildFromRemoteData: '
      'hasOneTimePreKey=$hasOneTimeKey oneTimePreKeyId=${data.oneTimePreKeyId ?? 0} '
      'signedPreKeyId=${data.signedPreKeyId} hasKyberPreKey=${data.hasKyberPreKey} deviceId=$kSignalDeviceId',
    );
    if (!hasOneTimeKey) {
      _onLog?.call(
        LogLevel.warn,
        'PreKeyBundleBuilder.buildFromRemoteData: server exhausted one-time pre-keys '
        '— building signed-pre-key-only bundle (reduced forward secrecy on first message)',
      );
    }

    final ECPublicKey? oneTimePreKey = data.publicOneTimePreKey != null
        ? _ecPublicKeyDecoder.decodeFromBase64(data.publicOneTimePreKey!)
        : null;

    return SignalPreKeyBundle(
      registrationId: 0,
      deviceId: kSignalDeviceId,
      preKeyId: data.oneTimePreKeyId ?? 0,
      preKey: oneTimePreKey,
      signedPreKeyId: data.signedPreKeyId,
      signedPreKey: _ecPublicKeyDecoder.decodeFromBase64(data.publicSignedPreKey),
      signedPreKeySignature: _decodeSignature(data.signedPreKeySignature),
      identityKey: _decodeIdentityKey(data.publicIdentityKey),
      kyberPreKey: data.hasKyberPreKey
          ? SignalKyberPreKey(
              id: data.kyberPreKeyId!,
              publicKey: base64Decode(data.publicKyberPreKey!),
              signature: base64Decode(data.kyberPreKeySignature!),
            )
          : null,
    );
  }

  IdentityKey _decodeIdentityKey(String publicIdentityKey) => IdentityKey.fromBytes(base64Decode(publicIdentityKey), _byteOffset);

  Uint8List _decodeSignature(String signedPreKeySignature) => base64Decode(signedPreKeySignature);
}
