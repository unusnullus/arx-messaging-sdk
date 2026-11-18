import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

import 'package:pipe_log/pipe_log.dart';
import '../constants.dart';
import '../facade/models/remote_pre_key_data.dart';
import 'ec_public_key_decoder.dart';
import 'signal_pre_key_bundle.dart';
import 'session_start_keys.dart';

class PreKeyBundleBuilder {
  static const int _byteOffset = 0;

  final EcPublicKeyDecoder _ecPublicKeyDecoder;
  final LogFn? _onLog;
  final bool Function() _initiatePqxdh;

  /// [initiatePqxdh] is the PQXDH kill switch (AM-1809 rollout): while it
  /// returns false a bundle's Kyber prekey is left out and the session is
  /// X3DH. It is read per bundle, so a remote flag takes effect at once. It
  /// only governs sessions this device starts; inbound PQXDH is unaffected.
  PreKeyBundleBuilder({EcPublicKeyDecoder? ecPublicKeyDecoder, LogFn? onLog, bool Function()? initiatePqxdh})
    : _ecPublicKeyDecoder = ecPublicKeyDecoder ?? const EcPublicKeyDecoder(),
      _onLog = onLog,
      _initiatePqxdh = initiatePqxdh ?? _always;

  static bool _always() => true;

  SignalPreKeyBundle build({required int contactRegistrationId, required SessionStartKeys keys}) {
    _onLog?.call(
      LogLevel.debug,
      'PreKeyBundleBuilder.build: contactRegistrationId=$contactRegistrationId '
      'oneTimePreKeyId=${keys.oneTimePreKeyId} signedPreKeyId=${keys.signedPreKeyId} '
      'deviceId=$kSignalDeviceId',
    );
    return SignalPreKeyBundle(
      registrationId: contactRegistrationId,
      deviceId: kSignalDeviceId,
      preKeyId: keys.oneTimePreKeyId,
      preKey: _ecPublicKeyDecoder.decodeFromBase64(keys.publicOneTimePreKey),
      signedPreKeyId: keys.signedPreKeyId,
      signedPreKey: _ecPublicKeyDecoder.decodeFromBase64(keys.publicSignedPreKey),
      signedPreKeySignature: _decodeSignature(keys.signedPreKeySignature),
      identityKey: _decodeIdentityKey(keys.publicIdentityKey),
    );
  }

  /// Builds a [PreKeyBundle] from [RemotePreKeyData] (opaque server response).
  ///
  /// Unlike [build], this handles the case where the server has exhausted
  /// one-time pre-keys ([data.publicOneTimePreKey] is null). In that case,
  /// a bundle without a one-time pre-key is built — X3DH proceeds with
  /// signed pre-key only (less forward secrecy for the first message, but
  /// functionally valid per the Signal spec).
  SignalPreKeyBundle buildFromRemoteData({required String peerId, required RemotePreKeyData data}) {
    final bool hasOneTimeKey = data.publicOneTimePreKey != null;
    _onLog?.call(
      LogLevel.info,
      'PreKeyBundleBuilder.buildFromRemoteData: peerId=$peerId '
      'hasOneTimePreKey=$hasOneTimeKey oneTimePreKeyId=${data.oneTimePreKeyId ?? 0} '
      'signedPreKeyId=${data.signedPreKeyId} hasKyberPreKey=${data.hasKyberPreKey} deviceId=$kSignalDeviceId',
    );
    if (!hasOneTimeKey) {
      _onLog?.call(
        LogLevel.warn,
        'PreKeyBundleBuilder.buildFromRemoteData: peerId=$peerId server exhausted one-time pre-keys '
        '— building signed-pre-key-only bundle (reduced forward secrecy on first message)',
      );
    }

    final ECPublicKey? oneTimePreKey = data.publicOneTimePreKey != null
        ? _ecPublicKeyDecoder.decodeFromBase64(data.publicOneTimePreKey!)
        : null;

    final bool usePqxdh = data.hasKyberPreKey && _initiatePqxdh();
    if (data.hasKyberPreKey && !usePqxdh) {
      _onLog?.call(
        LogLevel.info,
        'PreKeyBundleBuilder.buildFromRemoteData: peerId=$peerId PQXDH initiation is off — building an X3DH bundle',
      );
    }
    return SignalPreKeyBundle(
      registrationId: 0,
      deviceId: kSignalDeviceId,
      preKeyId: data.oneTimePreKeyId ?? 0,
      preKey: oneTimePreKey,
      signedPreKeyId: data.signedPreKeyId,
      signedPreKey: _ecPublicKeyDecoder.decodeFromBase64(data.publicSignedPreKey),
      signedPreKeySignature: _decodeSignature(data.signedPreKeySignature),
      identityKey: _decodeIdentityKey(data.publicIdentityKey),
      kyberPreKey: usePqxdh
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
