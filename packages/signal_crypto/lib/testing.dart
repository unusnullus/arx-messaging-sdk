/// In-memory store implementations for testing.
///
/// Import this barrel in test code only.
library;

export 'src/store_testing/in_memory_identity_key_store.dart';
export 'src/store_testing/in_memory_pre_key_store.dart';
export 'src/store_testing/in_memory_signed_pre_key_store.dart';
export 'src/store_testing/in_memory_session_store.dart';
export 'src/store_testing/sync_key_helpers.dart';
export 'src/store_testing/in_memory_protocol_store.dart';

// Test-only scheduling hook for deterministic peer-lock ordering checks.
export 'package:signal_crypto/src/protocol/session_crypto_mutex.dart' show sessionCryptoMutex;
// The types the Kyber helpers above return.
export 'src/keys/signal_pre_key_bundle.dart' show SignalKyberPreKey, SignalPreKeyBundle;
