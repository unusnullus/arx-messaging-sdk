/// Signal Protocol encryption, session management, and symmetric file crypto.
///
/// Public API — import this barrel in production code.
library;

export 'src/protocol/business_preparation.dart';

// Logging (optional onLog hooks — shared with comm_pipe via pipe_log)
export 'package:pipe_log/pipe_log.dart';

// ── Facade layer (PRD-179) ────────────────────────────────────────
export 'src/facade/crypto_event_stream.dart';
export 'src/facade/encryption_policy.dart';
export 'src/facade/exceptions.dart';
export 'src/facade/identity_change_decisions.dart';
export 'src/facade/models/peer_device_binding.dart';
export 'src/facade/peer_identity_verifier.dart';
export 'package:signal_crypto/src/facade/models/identity_change.dart';
export 'src/codec/event_decode_rejected.dart';

// ── Legacy exports (retained for backward compat — PRD-23 removes) ──

// Store interfaces
export 'src/store/signal_identity_key_store.dart';
export 'src/store/signal_pre_key_store.dart';
export 'src/store/signal_session_store.dart';
export 'src/store/signal_signed_pre_key_store.dart';
export 'src/store/signal_protocol_store.dart';

// Signal value types (AM-1809)
export 'signal_types.dart';

// Constants
export 'src/constants.dart';

// Protocol
export 'src/protocol/address_parser.dart';
export 'src/protocol/compression_service.dart';
export 'src/protocol/decrypt_failure_classifier.dart';
export 'src/protocol/decryption_result.dart';
export 'src/protocol/decryption_service.dart';
export 'src/protocol/encryption_service.dart';
export 'src/protocol/rust_signal_engine.dart';
export 'src/protocol/session_service.dart';

// Key management
export 'src/keys/ec_public_key_decoder.dart';
export 'src/keys/identity_signatures.dart';
export 'src/keys/key_generator.dart';
export 'src/keys/pre_key_bundle_builder.dart';
export 'src/keys/registration_keys.dart';
export 'src/keys/signal_pre_key_bundle.dart';

// File crypto
export 'src/file_crypto/symmetric_encryption_service.dart';
export 'src/file_crypto/symmetric_encryption_result.dart';
export 'src/file_crypto/aes_gcm_impl.dart';
export 'src/file_crypto/native_file_cipher.dart';

// Persistence (database opener + DAO/entity types needed for one-time data migration)
export 'package:signal_crypto/src/persistence/common_sqlite_identity_change_store.dart'
    show CommonSqliteIdentityChangeStore, IdentityChangePersistenceException;
export 'src/persistence/signal_key_activity_watch.dart';
export 'src/persistence/signal_key_cipher.dart' show SignalKeyCipher, SignalKeyStoreException, SignalKeyStoreFailure;
export 'src/persistence/signal_key_database.dart';
export 'src/persistence/signal_key_open_factory.dart';
export 'src/persistence/signal_key_store_paths.dart' show SignalKeyStoreKind, SignalKeyStorePaths;
export 'src/persistence/signal_store_migrator.dart' if (dart.library.js_interop) 'src/persistence/signal_store_migrator_web.dart';
export 'package:signal_crypto/src/persistence/sqlite_identity_change_store.dart';
export 'src/persistence/sqlite_reader_pool_drain.dart';
export 'src/persistence/cypher_key_dao.dart';
export 'src/persistence/cypher_key_entity.dart';
export 'package:signal_crypto/src/persistence/legacy_signal_import_exception.dart';

// SQLite store implementations
export 'src/store_impl/sqlite_identity_key_store.dart';
export 'src/store_impl/sqlite_pre_key_store.dart';
export 'src/store_impl/sqlite_signed_pre_key_store.dart';
export 'src/store_impl/sqlite_session_store.dart';
export 'src/store_impl/sqlite_protocol_store.dart';
