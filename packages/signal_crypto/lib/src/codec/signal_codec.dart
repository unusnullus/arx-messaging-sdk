import 'dart:convert';
import 'dart:typed_data';

import 'package:signal_crypto/signal_types.dart';

import '../facade/crypto_event_stream.dart';
import '../facade/encryption_policy.dart';
import '../facade/exceptions.dart';
import '../facade/models/remote_pre_key_data.dart';
import '../facade/peer_identity_verifier.dart';
import 'event_decode_rejected.dart';
import 'group_message_frame.dart';
import '../facade/pre_key_provider.dart';
import 'package:pipe_log/pipe_log.dart';
import '../keys/pre_key_bundle_builder.dart';
import '../protocol/address_parser.dart';
import '../protocol/compression_service.dart';
import '../protocol/decrypt_failure_classifier.dart';
import '../protocol/decryption_result.dart';
import '../protocol/decryption_service.dart';
import '../protocol/encryption_service.dart';
import '../protocol/session_service.dart';
import 'internal_session_manager.dart';
import 'payload_decode/compressed_json_decode.dart';
import 'payload_decode/uncompressed_json_fallback.dart';

/// All-in-one codec that the CommPipe EventCodec adapter delegates to.
///
/// Handles: JSON → compress → encrypt (if policy says so) → base64 encode
/// and the reverse. Auto-establishes sessions on encode. Decode failures
/// throw [DecryptionFailure] but NEVER destroy the session.
class SignalCodec {
  final SignalEncryptionService _encryptionService;
  final SignalDecryptionService _decryptionService;
  final CompressionService _compressionService;
  final EncryptionPolicy _encryptionPolicy;
  final SignalAddressParser _addressParser;
  final InternalSessionManager _sessionManager;
  final LogFn? _onLog;

  /// AM-1809 — when enabled, decode pairwise payloads without a gzip header
  /// as plain UTF-8 JSON for compatibility with legacy Android clients.
  /// Defaults to `false`. See
  /// `payload_decode/uncompressed_json_fallback.dart`.
  final bool _acceptUncompressedPayloads;

  /// [rememberRefusedIdentities]: whether a device whose identity key was refused
  /// is left alone for ten minutes. Pass false only if the host remembers refusals
  /// itself: every key fetch spends one of the device's one-time prekeys.
  SignalCodec({
    required SignalEncryptionService encryptionService,
    required SignalDecryptionService decryptionService,
    required CompressionService compressionService,
    required PreKeyProvider preKeyProvider,
    required EncryptionPolicy encryptionPolicy,
    required CryptoEventSink eventSink,
    required SignalSessionService sessionService,
    PreKeyBundleBuilder? bundleBuilder,
    SignalAddressParser? addressParser,
    LogFn? onLog,
    bool acceptUncompressedPayloads = false,
    bool rememberRefusedIdentities = true,
  }) : _encryptionService = encryptionService,
       _decryptionService = decryptionService,
       _compressionService = compressionService,
       _encryptionPolicy = encryptionPolicy,
       _addressParser = addressParser ?? SignalAddressParser(),
       _onLog = onLog,
       _acceptUncompressedPayloads = acceptUncompressedPayloads,
       _sessionManager = InternalSessionManager(
         sessionService: sessionService,
         preKeyProvider: preKeyProvider,
         bundleBuilder: bundleBuilder ?? PreKeyBundleBuilder(),
         addressParser: addressParser ?? SignalAddressParser(),
         eventSink: eventSink,
         onLog: onLog,
         rememberRefusedIdentities: rememberRefusedIdentities,
       );

  /// Encodes a payload for a recipient.
  ///
  /// Pipeline: JSON → gzip → [encrypt if policy] → base64.
  /// Auto-establishes session if missing (via [InternalSessionManager]).
  /// Throws [SessionNotEstablished] if session establishment fails, or a
  /// [PeerIdentityException] if the recipient's identity key is not admitted,
  /// or a [MissingKyberPreKeyException] if it publishes no Kyber prekey.
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required String eventTypeWireValue}) async {
    final bool willEncrypt = _encryptionPolicy.shouldEncrypt(eventTypeWireValue);
    _onLog?.call(
      LogLevel.debug,
      'encode: start eventType=$eventTypeWireValue '
      'fieldCount=${payload.length} willEncrypt=$willEncrypt',
    );

    try {
      final String jsonString = jsonEncode(payload);
      final Uint8List jsonBytes = Uint8List.fromList(utf8.encode(jsonString));
      final Uint8List compressed = _compressionService.compress(jsonBytes);
      _onLog?.call(
        LogLevel.debug,
        'encode: compressed eventType=$eventTypeWireValue '
        'jsonBytes=${jsonBytes.length} compressedBytes=${compressed.length}',
      );

      Uint8List wireBytes;
      if (willEncrypt) {
        await _sessionManager.ensureSession(recipientId);
        final SignalProtocolAddress address = _addressParser.parse(recipientId);
        wireBytes = await _encryptionService.encryptBytes(compressed, address);
        _onLog?.call(
          LogLevel.debug,
          'encode: encrypted eventType=$eventTypeWireValue '
          'compressedBytes=${compressed.length} cipherBytes=${wireBytes.length}',
        );
      } else {
        wireBytes = compressed;
        _onLog?.call(LogLevel.debug, 'encode: plaintext (policy) eventType=$eventTypeWireValue');
      }

      final String encoded = base64Encode(wireBytes);
      _onLog?.call(
        LogLevel.debug,
        'encode: done eventType=$eventTypeWireValue '
        'wireBytes=${wireBytes.length} base64Length=${encoded.length}',
      );
      return encoded;
    } catch (e, st) {
      _onLog?.call(LogLevel.warn, 'encode: failed eventType=$eventTypeWireValue error=${e.runtimeType}');
      Error.throwWithStackTrace(e, st);
    }
  }

  /// Decodes an encoded payload from a sender.
  ///
  /// Pipeline: base64 → [decrypt if policy] → gunzip → JSON.
  /// On failure: throws [DecryptionFailure] but NEVER modifies the session. A
  /// [PeerIdentityException] passes through unwrapped. A payload that is refused
  /// is an [EventDecodeRejected].
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required String eventTypeWireValue}) =>
      _decode(encodedPayload, senderId: senderId, eventTypeWireValue: eventTypeWireValue);

  /// AM-5301 — [decode], but [store] is awaited with the payload before the
  /// one-time key that opened it is stored as used
  /// ([SignalDecryptionService.decryptBytes], `beforeCommit`). If [store]
  /// throws, the key is as before and this throws a [DecryptionFailure]. Not
  /// called for a type that is not encrypted, on a protocol store without
  /// transactions, nor for a payload that cannot be
  /// read: that one fails as in [decode], with its key used. A payload over the
  /// size limit is refused with its key not used (AM-5664).
  Future<Map<String, dynamic>> decodeStoring(
    String encodedPayload, {
    required String senderId,
    required String eventTypeWireValue,
    required Future<void> Function(Map<String, dynamic> payload) store,
  }) => _decode(encodedPayload, senderId: senderId, eventTypeWireValue: eventTypeWireValue, store: store);

  /// PRD-141 Phase D2 — the decrypt before it stays on the calling (UI) isolate
  /// because the libsignal session store is not isolate-portable, but the
  /// post-decrypt plaintext pipeline (gunzip → utf8 → jsonDecode) is pure
  /// byte/string work. For large payloads it is worth moving off the UI
  /// isolate; small payloads decode inline because `Isolate.run`'s
  /// spawn + copy cost would dominate the tiny parse it replaces. The
  /// threshold is a named constant so it can be re-tuned from a trace.
  Future<Map<String, dynamic>> _readPayload(Uint8List bytes, String eventTypeWireValue) async {
    if (_acceptUncompressedPayloads && !hasGzipMagic(bytes)) {
      final Map<String, dynamic> payload = decodeUncompressedJson(bytes);
      _onLog?.call(
        LogLevel.info,
        'decode: non-gzip payload accepted (AM-1809 fallback) eventType=$eventTypeWireValue '
        'bytes=${bytes.length}',
      );
      return payload;
    }
    try {
      return decodeOffThread(bytes.length) ? await decodeCompressedJsonOffThread(bytes) : decodeCompressedJson(bytes);
    } on UnpackedTooLargeException {
      _onLog?.call(LogLevel.warn, 'decode: payload over the size limit eventType=$eventTypeWireValue');
      throw EventDecodeRejected(reason: DecodeRejectionReason.tooLarge, eventType: eventTypeWireValue);
    }
  }

  Future<Map<String, dynamic>> _decode(
    String encodedPayload, {
    required String senderId,
    required String eventTypeWireValue,
    Future<void> Function(Map<String, dynamic> payload)? store,
  }) async {
    final bool willDecrypt = _encryptionPolicy.shouldEncrypt(eventTypeWireValue);
    _onLog?.call(
      LogLevel.debug,
      'decode: start eventType=$eventTypeWireValue '
      'encodedLength=${encodedPayload.length} willDecrypt=$willDecrypt',
    );

    try {
      // Server pushes for plaintext event types pass `rawData` as a JSON object
      // string (`jsonEncode` in comm_pipe inbound transport), not base64(gzip(json)).
      // Encrypted types must never accept a leading `{` or `[` — policy gates that.
      final String trimmed = encodedPayload.trimLeft();
      if (trimmed.isEmpty) {
        _onLog?.call(LogLevel.warn, 'decode: empty wire payload eventType=$eventTypeWireValue');
        throw EventDecodeRejected(reason: DecodeRejectionReason.emptyPayload, eventType: eventTypeWireValue);
      }
      if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
        if (willDecrypt) {
          _onLog?.call(LogLevel.warn, 'decode: refused plaintext payload on encrypted event type=$eventTypeWireValue');
          throw EventDecodeRejected(reason: DecodeRejectionReason.plaintextOnEncryptedType, eventType: eventTypeWireValue);
        }
        return _decodePlaintextJson(encodedPayload, eventTypeWireValue: eventTypeWireValue, senderId: senderId);
      }

      final Uint8List wireBytes = base64Decode(encodedPayload);
      _onLog?.call(LogLevel.debug, 'decode: base64 decoded eventType=$eventTypeWireValue wireBytes=${wireBytes.length}');

      Uint8List decompressInput;
      Map<String, dynamic>? stored;
      EventDecodeRejected? refused;
      if (willDecrypt) {
        try {
          final SignalProtocolAddress address = _addressParser.parse(senderId);
          final DecryptionResult result = store == null || !_decryptionService.canHoldBack
              ? await _decryptionService.decryptBytes(wireBytes, address)
              : await _decryptionService.decryptBytes(
                  wireBytes,
                  address,
                  beforeCommit: (Uint8List plaintext) async {
                    final Map<String, dynamic> payload;
                    try {
                      payload = await _readPayload(plaintext, eventTypeWireValue);
                    } on EventDecodeRejected catch (rejection) {
                      // AM-5664: thrown before its key is stored as used, so the same message is refused the same way each time.
                      refused = rejection;
                      rethrow;
                    } catch (_) {
                      return; // Read again below, where it fails as without [store].
                    }
                    await store(payload);
                    stored = payload;
                  },
                );
          decompressInput = result.bytes;
          _onLog?.call(
            LogLevel.debug,
            'decode: decrypted eventType=$eventTypeWireValue '
            'cipherBytes=${wireBytes.length} compressedBytes=${result.bytes.length} '
            'sessionRegenerated=${result.sessionRegenerated}',
          );
        } catch (e) {
          if (refused case final EventDecodeRejected rejection) throw rejection;
          // A protocol store that keeps what it decrypted says so of one it refused before.
          if (e is UnpackedTooLargeException) {
            throw EventDecodeRejected(reason: DecodeRejectionReason.tooLarge, eventType: eventTypeWireValue);
          }
          if (e is DecryptionFailure || e is PeerIdentityException) rethrow;
          throw DecryptionFailure(peerId: senderId, reason: e.toString(), kind: classifyDecryptFailure(e));
        }
      } else {
        decompressInput = wireBytes;
        _onLog?.call(LogLevel.debug, 'decode: plaintext (policy) eventType=$eventTypeWireValue');
      }

      final Map<String, dynamic> result = stored ?? await _readPayload(decompressInput, eventTypeWireValue);
      _onLog?.call(
        LogLevel.debug,
        'decode: done eventType=$eventTypeWireValue '
        'compressedBytes=${decompressInput.length} fieldCount=${result.length}',
      );
      return result;
    } on EventDecodeRejected {
      rethrow;
    } catch (e, st) {
      if (e is DecryptionFailure) {
        _onLog?.call(LogLevel.warn, 'decode: decryption failure kind=${e.kind.name}');
      } else {
        _onLog?.call(LogLevel.warn, 'decode: failed error=${e.runtimeType}');
      }
      Error.throwWithStackTrace(e, st);
    }
  }

  Map<String, dynamic> _decodePlaintextJson(String encodedPayload, {required String eventTypeWireValue, required String senderId}) {
    if (encodedPayload.trimLeft().startsWith('[')) {
      final Object? parsed = jsonDecode(encodedPayload);
      _onLog?.call(LogLevel.debug, 'decode: raw JSON list eventType=$eventTypeWireValue');
      return <String, dynamic>{'items': parsed};
    }

    final Object? parsed = jsonDecode(encodedPayload);
    if (parsed is Map<String, dynamic>) {
      _onLog?.call(LogLevel.debug, 'decode: raw JSON map eventType=$eventTypeWireValue');
      return parsed;
    }
    if (parsed is Map) {
      return parsed.cast<String, dynamic>();
    }
    throw EventDecodeRejected(reason: DecodeRejectionReason.malformedPlaintext, eventType: eventTypeWireValue);
  }

  /// Encrypts raw bytes for a recipient using their Signal session.
  ///
  /// Unlike [encode], this performs ONLY Signal Protocol encryption —
  /// no JSON serialization, no compression, no base64 encoding.
  /// Auto-establishes a session if one does not exist.
  Future<Uint8List> encryptRawBytes(Uint8List plaintext, {required String recipientId}) async {
    _onLog?.call(LogLevel.debug, 'encryptRawBytes: start plaintextBytes=${plaintext.length}');
    await _sessionManager.ensureSession(recipientId);
    final SignalProtocolAddress address = _addressParser.parse(recipientId);
    final Uint8List cipher = await _encryptionService.encryptBytes(plaintext, address);
    _onLog?.call(LogLevel.debug, 'encryptRawBytes: done plaintextBytes=${plaintext.length} cipherBytes=${cipher.length}');
    return cipher;
  }

  /// Decrypts raw bytes from a sender using their Signal session.
  ///
  /// Unlike [decode], this performs ONLY Signal Protocol decryption —
  /// no base64 decoding, no decompression, no JSON parsing.
  Future<Uint8List> decryptRawBytes(Uint8List ciphertext, {required String senderId}) async {
    _onLog?.call(LogLevel.debug, 'decryptRawBytes: start cipherBytes=${ciphertext.length}');
    final SignalProtocolAddress address = _addressParser.parse(senderId);
    final DecryptionResult result = await _decryptionService.decryptBytes(ciphertext, address);
    _onLog?.call(
      LogLevel.debug,
      'decryptRawBytes: done cipherBytes=${ciphertext.length} '
      'plaintextBytes=${result.bytes.length} sessionRegenerated=${result.sessionRegenerated}',
    );
    return result.bytes;
  }

  // ── Sender Keys (retired, AM-1809) ──────────────────────────────────────
  //
  // Groups are sent pairwise (one 1:1-encrypted copy per device). A frame that
  // was Sender-Key encrypted by an older client can no longer be decrypted: it
  // takes the undecryptable path below so the host still quarantines it and can
  // record a content nack for the group.

  /// Whether [encodedPayload] is a retired Sender-Key group message — i.e. a
  /// base64 blob whose decoded bytes carry the [GroupMessageFrame] marker.
  ///
  /// Lets a transport adapter route an inbound payload to [rejectSenderKeyMessage]
  /// instead of the pairwise [decode] WITHOUT depending on the wire event type:
  /// the signal lives in the (self-describing) blob itself. Returns false for
  /// plaintext JSON and any non-base64 / unmarked payload.
  bool isSenderKeyMessage(String encodedPayload) {
    final String trimmed = encodedPayload.trimLeft();
    if (trimmed.isEmpty || trimmed.startsWith('{') || trimmed.startsWith('[')) {
      return false;
    }
    try {
      return GroupMessageFrame.looksLikeFrame(base64Decode(encodedPayload));
    } catch (_) {
      return false;
    }
  }

  /// Always throws a [DecryptionFailure] for a Sender-Key group message from
  /// [senderId]: the cipher is no longer supported, so the bytes can never be
  /// decrypted. The failure is typed [DecryptFailureKind.noSession] (quarantine,
  /// never retried) and carries the cleartext group id read from the frame when
  /// it is readable, so the host still records a group content nack.
  Never rejectSenderKeyMessage(String encodedPayload, {required String senderId}) {
    String? groupId;
    try {
      final String id = GroupMessageFrame.fromBytes(base64Decode(encodedPayload)).groupId;
      groupId = id.isEmpty ? null : id;
    } catch (_) {
      groupId = null;
    }
    _onLog?.call(LogLevel.warn, 'decode: Sender-Key message is no longer supported');
    throw DecryptionFailure(
      peerId: senderId,
      reason: 'Sender-Key group messages are no longer supported',
      kind: DecryptFailureKind.noSession,
      groupId: groupId,
    );
  }

  /// Resets the session for a peer whose identity keys have changed.
  ///
  /// Called ONLY when the server signals that a contact re-registered or
  /// restored their account. After reset, the next [encode] call to this
  /// peer will attempt a new session. The identity pin and durable decision
  /// survive the reset; session establishment still uses its existing policy.
  ///
  /// This is NOT called on decode failure. Decode failures leave the
  /// session intact — the Double Ratchet is self-healing.
  Future<void> resetPeerSession(String peerId) {
    _onLog?.call(LogLevel.info, 'resetPeerSession');
    return _sessionManager.resetPeerSession(peerId);
  }

  /// PRD-203 hardening — non-destructive re-heal for [peerId]. Fetches a fresh
  /// pre-key bundle BEFORE touching the existing session; on fetch failure the
  /// session is left intact (see [InternalSessionManager.rebuildSession]).
  /// Used by the recipient-side heal so a rebuild that cannot be satisfied
  /// (one-time-prekey exhaustion, a degenerate bundle, a transport error) never
  /// strands the peer with a deleted session. Emits [PeerSecureChannelReset]
  /// only on the success path.
  Future<void> rebuildPeerSession(String peerId) {
    _onLog?.call(LogLevel.info, 'rebuildPeerSession');
    return _sessionManager.rebuildSession(peerId);
  }

  Future<void> restartUnansweredSession(String peerId) => _sessionManager.restartUnansweredSession(peerId);

  /// PRD-153D — proactively establish a session for [peerId] from an already
  /// fetched [bundle] (a sibling device's `signal_identities` entry). Idempotent
  /// (no-op if a session exists). See [InternalSessionManager.ensureSessionWithBundle].
  Future<void> ensureSessionWithBundle(String peerId, RemotePreKeyData bundle) {
    _onLog?.call(LogLevel.info, 'ensureSessionWithBundle');
    return _sessionManager.ensureSessionWithBundle(peerId, bundle);
  }

  /// Removes a sibling device session while retaining its identity pin and
  /// durable decision. See [InternalSessionManager.deleteSession].
  Future<void> removeSession(String peerId) {
    _onLog?.call(LogLevel.info, 'removeSession');
    return _sessionManager.deleteSession(peerId);
  }
}
