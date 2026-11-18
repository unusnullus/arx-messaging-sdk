/// PRD-279F §4.2 — the codec's post-decrypt plaintext decode (gunzip → utf8 →
/// JSON), per platform. A **conditional barrel** like `gzip_platform.dart`:
///
/// - `compressed_json_decode_io.dart` — native. `dart:io`'s gzip, and the
///   PRD-141 D2 off-isolate path (`Isolate.run`) for payloads of 16 KiB and
///   over: the code `signal_codec.dart` carried before this seam, moved
///   unchanged.
/// - `compressed_json_decode_web.dart` — browser. Decodes inline: there is no
///   `dart:isolate` in a browser build (PRD-279I §4.2 row 3), and a web worker
///   is out of V1 — the main-thread cost is the PRD-279 §22 decision 12 budget.
///
/// Callers keep one shape on both arms:
/// `decodeOffThread(n) ? await decodeCompressedJsonOffThread(x) : decodeCompressedJson(x)`.
library;

export 'compressed_json_decode_io.dart' if (dart.library.js_interop) 'compressed_json_decode_web.dart';
