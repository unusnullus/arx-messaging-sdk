/// In-memory store implementations for testing.
///
/// Import this barrel in test code only.
library;

export 'src/store_testing/in_memory_identity_key_store.dart';
export 'src/store_testing/in_memory_pre_key_store.dart';
export 'src/store_testing/in_memory_sender_key_store.dart';
export 'src/store_testing/in_memory_signed_pre_key_store.dart';
export 'src/store_testing/in_memory_session_store.dart';
export 'src/store_testing/in_memory_protocol_store.dart';

// Test-only scheduling hook for deterministic peer-lock ordering checks.
export 'package:signal_crypto/src/protocol/session_crypto_mutex.dart' show sessionCryptoMutex;
