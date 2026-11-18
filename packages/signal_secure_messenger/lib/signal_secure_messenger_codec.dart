/// Browser-safe codec surface of `signal_secure_messenger` (PRD-279F, AM-2611):
/// the production [SignalEventCodec] adapter and the crypto-internal
/// [SignalEventTypes], without the messenger facade.
///
/// The full `signal_secure_messenger.dart` barrel re-exports
/// `package:comm_pipe/comm_pipe.dart` (its SQLite store reaches `dart:ffi`),
/// and its `SecureMessenger` API takes `dart:io` `File`s, so a web root
/// cannot import it. Both files exported here depend only on
/// `comm_pipe_core` and `signal_crypto_messaging`.
library;

export 'src/adapters/signal_event_codec.dart';
export 'src/types/signal_event_types.dart';
