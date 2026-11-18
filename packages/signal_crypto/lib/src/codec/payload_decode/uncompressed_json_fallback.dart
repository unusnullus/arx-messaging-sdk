import 'dart:convert';
import 'dart:typed_data';

/// AM-1809 — temporary non-gzip decoder fallback for xmessenger-android.
///
/// Old Android clients send `JSON → SessionCipher.encrypt → base64` with no
/// gzip step. Their messages can still sit in the server mailbox (7-day
/// retention) when the first comm_pipe-based Android release starts, so that
/// release has to decode them. New clients always gzip.
///
/// Enabled only through `SignalCodec(acceptUncompressedPayloads: true)`; arx
/// never sets it. Remove one release after the first forced Android release,
/// once the mailbox retention has passed.

/// `true` when [bytes] starts with the gzip magic number `0x1f 0x8b`.
bool hasGzipMagic(Uint8List bytes) => bytes.length >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b;

/// Decodes [bytes] as plain UTF-8 JSON with an object at the top level.
Map<String, dynamic> decodeUncompressedJson(Uint8List bytes) => jsonDecode(utf8.decode(bytes)) as Map<String, dynamic>;
