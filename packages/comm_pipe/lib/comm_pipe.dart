/// Unified communication pipe for incoming and outgoing event transport.
///
/// Provides a single facade ([CommPipe]) for pushing outbound events,
/// subscribing to inbound events, and tracking delivery status — all with
/// pluggable codecs, transports, and persistent storage.
library comm_pipe;

// Everything a browser can compile (PRD-279E E.1)…
export 'comm_pipe_core.dart';

// …and the native-only rest.
// Store — SQLite (`sqlite3` → `dart:ffi`); the browser store is PRD-279D's.
export 'src/store/impl/event_store_sqlite.dart';
export 'src/store/impl/file_sync.dart' show syncFile;

// Utils — wallet token registration (`dart:io` + `web3dart`); tools and tests.
export 'src/utils/token_registration_util.dart';
