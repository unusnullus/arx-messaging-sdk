import 'dart:convert';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide SignalProtocolStore;

import '../facade/crypto_event_stream.dart';
import '../facade/encryption_policy.dart';
import '../facade/exceptions.dart';
import '../facade/models/remote_pre_key_data.dart';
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
import '../protocol/group_decryption_service.dart';
import '../protocol/group_encryption_service.dart';
import '../protocol/session_service.dart';
import '../protocol/skdm_service.dart';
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
  // Group messaging (Sender Keys, PRD-154). Null when the codec is built
  // without group support — the group methods then throw a clear StateError.
  final GroupEncryptionService? _groupEncryptionService;
  final GroupDecryptionService? _groupDecryptionService;
  final SkdmService? _skdmService;
  final LogFn? _onLog;

  /// AM-1809 — temporary: when `true`, a pairwise payload that does not start
  /// with the gzip magic is decoded as plain UTF-8 JSON (old xmessenger-android
  /// clients did not gzip). Default `false`; see
  /// `payload_decode/uncompressed_json_fallback.dart`.
  final bool _acceptUncompressedPayloads;

  SignalCodec({
    required SignalEncryptionService encryptionService,
    required SignalDecryptionService decryptionService,
    required CompressionService compressionService,
    required PreKeyProvider preKeyProvider,
    required EncryptionPolicy encryptionPolicy,
    required CryptoEventSink eventSink,
    required SignalSessionService sessionService,
    GroupEncryptionService? groupEncryptionService,
    GroupDecryptionService? groupDecryptionService,
    SkdmService? skdmService,
    PreKeyBundleBuilder? bundleBuilder,
    SignalAddressParser? addressParser,
    LogFn? onLog,
    bool acceptUncompressedPayloads = false,
  }) : _encryptionService = encryptionService,
       _decryptionService = decryptionService,
       _compressionService = compressionService,
       _encryptionPolicy = encryptionPolicy,
       _addressParser = addressParser ?? SignalAddressParser(),
       _groupEncryptionService = groupEncryptionService,
       _groupDecryptionService = groupDecryptionService,
       _skdmService = skdmService,
       _onLog = onLog,
       _acceptUncompressedPayloads = acceptUncompressedPayloads,
       _sessionManager = InternalSessionManager(
         sessionService: sessionService,
         preKeyProvider: preKeyProvider,
         bundleBuilder: bundleBuilder ?? PreKeyBundleBuilder(),
         addressParser: addressParser ?? SignalAddressParser(),
         eventSink: eventSink,
         onLog: onLog,
       );

  /// Encodes a payload for a recipient.
  ///
  /// Pipeline: JSON → gzip → [encrypt if policy] → base64.
  /// Auto-establishes session if missing (via [InternalSessionManager]).
  /// Throws [SessionNotEstablished] if session establishment fails.
  Future<String> encode(Map<String, dynamic> payload, {required String recipientId, required String eventTypeWireValue}) async {
    final bool willEncrypt = _encryptionPolicy.shouldEncrypt(eventTypeWireValue);
    _onLog?.call(
      LogLevel.debug,
      'encode: start eventType=$eventTypeWireValue recipientId=$recipientId '
      'fieldCount=${payload.length} willEncrypt=$willEncrypt',
    );

    try {
      final String jsonString = jsonEncode(payload);
      final Uint8List jsonBytes = Uint8List.fromList(utf8.encode(jsonString));
      final Uint8List compressed = _compressionService.compress(jsonBytes);
      _onLog?.call(
        LogLevel.debug,
        'encode: compressed eventType=$eventTypeWireValue recipientId=$recipientId '
        'jsonBytes=${jsonBytes.length} compressedBytes=${compressed.length}',
      );

      Uint8List wireBytes;
      if (willEncrypt) {
        await _sessionManager.ensureSession(recipientId);
        final SignalProtocolAddress address = _addressParser.parse(recipientId);
        wireBytes = await _encryptionService.encryptBytes(compressed, address);
        _onLog?.call(
          LogLevel.debug,
          'encode: encrypted eventType=$eventTypeWireValue recipientId=$recipientId '
          'compressedBytes=${compressed.length} cipherBytes=${wireBytes.length}',
        );
      } else {
        wireBytes = compressed;
        _onLog?.call(LogLevel.debug, 'encode: plaintext (policy) eventType=$eventTypeWireValue recipientId=$recipientId');
      }

      final String encoded = base64Encode(wireBytes);
      _onLog?.call(
        LogLevel.debug,
        'encode: done eventType=$eventTypeWireValue recipientId=$recipientId '
        'wireBytes=${wireBytes.length} base64Length=${encoded.length}',
      );
      return encoded;
    } catch (e, st) {
      _onLog?.call(LogLevel.warn, 'encode: failed eventType=$eventTypeWireValue recipientId=$recipientId error=$e');
      Error.throwWithStackTrace(e, st);
    }
  }

  /// Decodes an encoded payload from a sender.
  ///
  /// Pipeline: base64 → [decrypt if policy] → gunzip → JSON.
  /// On failure: throws [DecryptionFailure] but NEVER modifies the session.
  Future<Map<String, dynamic>> decode(String encodedPayload, {required String senderId, required String eventTypeWireValue}) async {
    final bool willDecrypt = _encryptionPolicy.shouldEncrypt(eventTypeWireValue);
    _onLog?.call(
      LogLevel.debug,
      'decode: start eventType=$eventTypeWireValue senderId=$senderId '
      'encodedLength=${encodedPayload.length} willDecrypt=$willDecrypt',
    );

    try {
      // Server pushes for plaintext event types pass `rawData` as a JSON object
      // string (`jsonEncode` in comm_pipe inbound transport), not base64(gzip(json)).
      // Encrypted types must never accept a leading `{` or `[` — policy gates that.
      final String trimmed = encodedPayload.trimLeft();
      if (trimmed.isEmpty) {
        _onLog?.call(LogLevel.warn, 'decode: empty wire payload eventType=$eventTypeWireValue senderId=$senderId');
        throw EventDecodeRejected(reason: DecodeRejectionReason.emptyPayload, eventType: eventTypeWireValue);
      }
      if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
        if (willDecrypt) {
          _onLog?.call(LogLevel.warn, 'decode: refused plaintext payload on encrypted event type=$eventTypeWireValue senderId=$senderId');
          throw EventDecodeRejected(reason: DecodeRejectionReason.plaintextOnEncryptedType, eventType: eventTypeWireValue);
        }
        return _decodePlaintextJson(encodedPayload, eventTypeWireValue: eventTypeWireValue, senderId: senderId);
      }

      final Uint8List wireBytes = base64Decode(encodedPayload);
      _onLog?.call(LogLevel.debug, 'decode: base64 decoded eventType=$eventTypeWireValue senderId=$senderId wireBytes=${wireBytes.length}');

      Uint8List decompressInput;
      if (willDecrypt) {
        try {
          final SignalProtocolAddress address = _addressParser.parse(senderId);
          final DecryptionResult result = await _decryptionService.decryptBytes(wireBytes, address);
          decompressInput = result.bytes;
          _onLog?.call(
            LogLevel.debug,
            'decode: decrypted eventType=$eventTypeWireValue senderId=$senderId '
            'cipherBytes=${wireBytes.length} compressedBytes=${result.bytes.length} '
            'sessionRegenerated=${result.sessionRegenerated}',
          );
        } catch (e) {
          if (e is DecryptionFailure) rethrow;
          throw DecryptionFailure(peerId: senderId, reason: e.toString(), kind: classifyDecryptFailure(e));
        }
      } else {
        decompressInput = wireBytes;
        _onLog?.call(LogLevel.debug, 'decode: plaintext (policy) eventType=$eventTypeWireValue senderId=$senderId');
      }

      // PRD-141 Phase D2 — the decrypt above stays on the calling (UI) isolate
      // because the libsignal session store is not isolate-portable, but the
      // post-decrypt plaintext pipeline (gunzip → utf8 → jsonDecode) is pure
      // byte/string work. For large payloads it is worth moving off the UI
      // isolate; small payloads decode inline because `Isolate.run`'s
      // spawn + copy cost would dominate the tiny parse it replaces. The
      // threshold is a named constant so it can be re-tuned from a trace.
      final Map<String, dynamic> result;
      if (_acceptUncompressedPayloads && !hasGzipMagic(decompressInput)) {
        result = decodeUncompressedJson(decompressInput);
        _onLog?.call(
          LogLevel.info,
          'decode: non-gzip payload accepted (AM-1809 fallback) eventType=$eventTypeWireValue senderId=$senderId '
          'bytes=${decompressInput.length}',
        );
      } else {
        result = decodeOffThread(decompressInput.length)
            ? await decodeCompressedJsonOffThread(decompressInput)
            : decodeCompressedJson(decompressInput);
      }
      _onLog?.call(
        LogLevel.debug,
        'decode: done eventType=$eventTypeWireValue senderId=$senderId '
        'compressedBytes=${decompressInput.length} fieldCount=${result.length}',
      );
      return result;
    } on EventDecodeRejected {
      rethrow;
    } catch (e, st) {
      if (e is DecryptionFailure) {
        _onLog?.call(LogLevel.warn, 'decode: decryption failure senderId=$senderId reason=${e.reason}');
      } else {
        _onLog?.call(LogLevel.warn, 'decode: failed senderId=$senderId error=$e');
      }
      Error.throwWithStackTrace(e, st);
    }
  }

  Map<String, dynamic> _decodePlaintextJson(String encodedPayload, {required String eventTypeWireValue, required String senderId}) {
    if (encodedPayload.trimLeft().startsWith('[')) {
      final Object? parsed = jsonDecode(encodedPayload);
      _onLog?.call(LogLevel.debug, 'decode: raw JSON list eventType=$eventTypeWireValue senderId=$senderId');
      return <String, dynamic>{'items': parsed};
    }

    final Object? parsed = jsonDecode(encodedPayload);
    if (parsed is Map<String, dynamic>) {
      _onLog?.call(LogLevel.debug, 'decode: raw JSON map eventType=$eventTypeWireValue senderId=$senderId');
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
    _onLog?.call(LogLevel.debug, 'encryptRawBytes: start recipientId=$recipientId plaintextBytes=${plaintext.length}');
    await _sessionManager.ensureSession(recipientId);
    final SignalProtocolAddress address = _addressParser.parse(recipientId);
    final Uint8List cipher = await _encryptionService.encryptBytes(plaintext, address);
    _onLog?.call(
      LogLevel.debug,
      'encryptRawBytes: done recipientId=$recipientId plaintextBytes=${plaintext.length} cipherBytes=${cipher.length}',
    );
    return cipher;
  }

  /// Decrypts raw bytes from a sender using their Signal session.
  ///
  /// Unlike [decode], this performs ONLY Signal Protocol decryption —
  /// no base64 decoding, no decompression, no JSON parsing.
  Future<Uint8List> decryptRawBytes(Uint8List ciphertext, {required String senderId}) async {
    _onLog?.call(LogLevel.debug, 'decryptRawBytes: start senderId=$senderId cipherBytes=${ciphertext.length}');
    final SignalProtocolAddress address = _addressParser.parse(senderId);
    final DecryptionResult result = await _decryptionService.decryptBytes(ciphertext, address);
    _onLog?.call(
      LogLevel.debug,
      'decryptRawBytes: done senderId=$senderId cipherBytes=${ciphertext.length} '
      'plaintextBytes=${result.bytes.length} sessionRegenerated=${result.sessionRegenerated}',
    );
    return result.bytes;
  }

  // ── Group messaging (Sender Keys, PRD-154) ──────────────────────────────
  //
  // Group methods require the codec to have been built with the group services.
  // When absent they throw a [StateError] so a mis-wired call site fails loudly
  // instead of silently degrading. Direct (1:1) paths above are unaffected.

  /// Encodes [payload] as a group message, encrypting it ONCE with this
  /// device's Sender Key for [groupId]. The resulting blob is delivered
  /// unchanged to every member device.
  ///
  /// Pipeline: JSON → gzip → group-encrypt → frame(groupId) → base64.
  /// The group id is embedded as a cleartext frame ([GroupMessageFrame]) so the
  /// recipient can pick the Sender Key before decrypting. [selfId] is this
  /// device's own address id (the sender). Requires this device's Sender Key to
  /// exist — build it first via [buildGroupDistributionMessage]; otherwise the
  /// underlying cipher throws [NoSessionException].
  Future<String> encodeGroup(Map<String, dynamic> payload, {required String groupId, required String selfId}) async {
    final GroupEncryptionService service =
        _groupEncryptionService ?? (throw StateError('encodeGroup: SignalCodec was built without a GroupEncryptionService'));
    final SenderKeyName senderKeyName = SenderKeyName(groupId, _addressParser.parse(selfId));
    _onLog?.call(LogLevel.debug, 'encodeGroup: start groupId=$groupId selfId=$selfId fieldCount=${payload.length}');

    try {
      final String jsonString = jsonEncode(payload);
      final Uint8List jsonBytes = Uint8List.fromList(utf8.encode(jsonString));
      final Uint8List compressed = _compressionService.compress(jsonBytes);
      final Uint8List ciphertext = await service.encryptBytes(compressed, senderKeyName);
      final Uint8List framed = GroupMessageFrame(groupId: groupId, ciphertext: ciphertext).toBytes();
      final String encoded = base64Encode(framed);
      _onLog?.call(
        LogLevel.debug,
        'encodeGroup: done groupId=$groupId selfId=$selfId '
        'jsonBytes=${jsonBytes.length} compressedBytes=${compressed.length} cipherBytes=${ciphertext.length} base64Length=${encoded.length}',
      );
      return encoded;
    } catch (e, st) {
      _onLog?.call(LogLevel.warn, 'encodeGroup: failed groupId=$groupId selfId=$selfId error=$e');
      Error.throwWithStackTrace(e, st);
    }
  }

  /// Decodes a group [encodedPayload] sent by [senderId].
  ///
  /// Pipeline: base64 → unframe(groupId) → group-decrypt → gunzip → JSON.
  /// The group id is read from the cleartext frame, so it is NOT a parameter.
  /// Requires the sender's SKDM to have been processed first via
  /// [processGroupDistributionMessage]. On decode/decrypt failure throws
  /// [DecryptionFailure]; never mutates stored keys.
  Future<Map<String, dynamic>> decodeGroup(String encodedPayload, {required String senderId}) async {
    final GroupDecryptionService service =
        _groupDecryptionService ?? (throw StateError('decodeGroup: SignalCodec was built without a GroupDecryptionService'));
    _onLog?.call(LogLevel.debug, 'decodeGroup: start senderId=$senderId encodedLength=${encodedPayload.length}');

    // PRD-241 §4.0 IT-0 — captured from the cleartext frame so a decode failure can
    // be annotated with its group id (for the group placeholder + group_key_nack).
    String groupId = '';
    try {
      Uint8List decompressInput;
      try {
        final GroupMessageFrame frame = GroupMessageFrame.fromBytes(base64Decode(encodedPayload));
        groupId = frame.groupId;
        final SenderKeyName senderKeyName = SenderKeyName(groupId, _addressParser.parse(senderId));
        decompressInput = await service.decryptBytes(frame.ciphertext, senderKeyName);
      } catch (e) {
        if (e is DecryptionFailure) rethrow;
        throw DecryptionFailure(
          peerId: senderId,
          reason: e.toString(),
          kind: classifyDecryptFailure(e),
          groupId: groupId.isEmpty ? null : groupId,
        );
      }

      // Mirrors [decode]: large payloads decompress + parse off the calling
      // isolate; small ones stay inline (spawn cost would dominate).
      final Map<String, dynamic> result = decodeOffThread(decompressInput.length)
          ? await decodeCompressedJsonOffThread(decompressInput)
          : decodeCompressedJson(decompressInput);
      _onLog?.call(
        LogLevel.debug,
        'decodeGroup: done groupId=$groupId senderId=$senderId '
        'compressedBytes=${decompressInput.length} fieldCount=${result.length}',
      );
      return result;
    } on DecryptionFailure catch (e) {
      _onLog?.call(LogLevel.warn, 'decodeGroup: decryption failure senderId=$senderId groupId=$groupId reason=${e.reason}');
      // Annotate with the group id if the failure (e.g. raised by decryptBytes,
      // which does not know the group) does not already carry it.
      throw e.groupId == null && groupId.isNotEmpty ? e.withGroupId(groupId) : e;
    } catch (e) {
      // PRD-241 §4.0 IT-3 — a failure in the POST-decrypt stage (decompress / JSON
      // parse) of a KNOWN group message must NOT escape untyped: an untyped error
      // reaches the pipe's generic error path and is retried forever, silently.
      // This is the CONFIRMED chain-desync mode — the group SenderKeyMessage
      // authenticates the ciphertext with the shared signing key (so the signature
      // passes) but the AES-CBC message key comes from the ratchet chain, so a
      // desynced receiver decrypts to garbage that clears PKCS7 padding and then
      // fails gzip/JSON here. By this point the frame has parsed, so `groupId` is
      // set: surface a TYPED group DecryptionFailure so the durability layer
      // quarantines it (+ group placeholder + group_key_nack) instead of looping.
      _onLog?.call(LogLevel.warn, 'decodeGroup: post-decrypt failure senderId=$senderId groupId=$groupId error=$e');
      throw DecryptionFailure(
        peerId: senderId,
        reason: e.toString(),
        kind: classifyDecryptFailure(e),
        groupId: groupId.isEmpty ? null : groupId,
      );
    }
  }

  /// Whether [encodedPayload] is a Sender-Key group message (PRD-154) — i.e.
  /// a base64 blob whose decoded bytes carry the [GroupMessageFrame] marker.
  ///
  /// Lets a transport adapter route an inbound payload to [decodeGroup] vs the
  /// pairwise [decode] WITHOUT depending on the wire event type or a
  /// side-channel field: the signal lives in the (self-describing) blob itself.
  /// Returns false for plaintext JSON and any non-base64 / unmarked payload.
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

  /// Builds (or returns the existing) SKDM for this device's Sender Key in
  /// [groupId]. The returned bytes must be pairwise-encrypted and delivered to
  /// each group member so they can decrypt this device's group messages.
  Future<Uint8List> buildGroupDistributionMessage({required String groupId, required String selfId}) {
    final SkdmService service =
        _skdmService ?? (throw StateError('buildGroupDistributionMessage: SignalCodec was built without an SkdmService'));
    return service.createDistributionMessage(SenderKeyName(groupId, _addressParser.parse(selfId)));
  }

  /// Processes a received [skdmBytes] from [senderId] within [groupId], storing
  /// their Sender Key so their future group messages decode.
  ///
  /// PRD-261 IT-2 — [replaceUnusableState] forwards the usability-aware repair:
  /// when the caller has proven the stored chain for this `(group, sender)` is
  /// unusable (a decode failure + a fresh nack), it drops the stale state before
  /// re-adopting so the fresh SKDM is not shadowed. Defaults to false (the IT-9
  /// backlog-preserving skip); the channel broadcast path uses the default.
  Future<void> processGroupDistributionMessage(
    Uint8List skdmBytes, {
    required String groupId,
    required String senderId,
    bool replaceUnusableState = false,
  }) {
    final SkdmService service =
        _skdmService ?? (throw StateError('processGroupDistributionMessage: SignalCodec was built without an SkdmService'));
    return service.processDistributionMessage(
      SenderKeyName(groupId, _addressParser.parse(senderId)),
      skdmBytes,
      replaceUnusableState: replaceUnusableState,
    );
  }

  /// PRD-235 IT-9 #4 — deletes the Sender Key stored for [memberId] in [groupId]
  /// (a device address). Passing this device's OWN address rotates our key
  /// (next send regenerates a fresh one); passing a removed member's address
  /// drops the key we held for them.
  Future<void> deleteGroupSenderKey({required String groupId, required String memberId}) {
    final SkdmService service = _skdmService ?? (throw StateError('deleteGroupSenderKey: SignalCodec was built without an SkdmService'));
    return service.deleteSenderKey(SenderKeyName(groupId, _addressParser.parse(memberId)));
  }

  /// Whether this device has already built its own Sender Key for [groupId]
  /// (i.e. has distributed, or is ready to distribute, to the group). Lets the
  /// orchestration layer make distribution idempotent without generating a key
  /// as a side effect.
  Future<bool> hasGroupSenderKey({required String groupId, required String selfId}) {
    final SkdmService service = _skdmService ?? (throw StateError('hasGroupSenderKey: SignalCodec was built without an SkdmService'));
    return service.hasSenderKey(SenderKeyName(groupId, _addressParser.parse(selfId)));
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
    _onLog?.call(LogLevel.info, 'resetPeerSession: peerId=$peerId');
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
    _onLog?.call(LogLevel.info, 'rebuildPeerSession: peerId=$peerId');
    return _sessionManager.rebuildSession(peerId);
  }

  /// PRD-153D — proactively establish a session for [peerId] from an already
  /// fetched [bundle] (a sibling device's `signal_identities` entry). Idempotent
  /// (no-op if a session exists). See [InternalSessionManager.ensureSessionWithBundle].
  Future<void> ensureSessionWithBundle(String peerId, RemotePreKeyData bundle) {
    _onLog?.call(LogLevel.info, 'ensureSessionWithBundle: peerId=$peerId');
    return _sessionManager.ensureSessionWithBundle(peerId, bundle);
  }

  /// Removes a sibling device session while retaining its identity pin and
  /// durable decision. See [InternalSessionManager.deleteSession].
  Future<void> removeSession(String peerId) {
    _onLog?.call(LogLevel.info, 'removeSession: peerId=$peerId');
    return _sessionManager.deleteSession(peerId);
  }
}
