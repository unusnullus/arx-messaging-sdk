/// Browser-safe messaging surface of `signal_crypto` (PRD-279F, AM-2611).
///
/// Everything a text-messaging client needs, and nothing that pulls in a
/// native-only library:
/// - the production [SignalCodec] and its services (encryption, decryption,
///   sessions, compression, prekey bundles);
/// - the group cipher (Sender Keys, PRD-154): [GroupEncryptionService],
///   [GroupDecryptionService], [SkdmService] and the cleartext
///   [GroupMessageFrame], which ARX Web's inbound group path needs (PRD-279J
///   M0.6, AM-2807). They were already in this barrel's closure through
///   [SignalCodec]; exporting them adds no library to it;
/// - key generation and [SignalCryptoKeyManager];
/// - durable identity decisions through [CommonSqliteIdentityChangeStore],
///   with a host-supplied persistence barrier (AM-3212);
/// - the protocol store interfaces, so a client can supply its own stores.
///
/// Deliberately absent: file crypto (`dart:io`, `dart:isolate`, and
/// `package:cryptography`'s `dart:ffi` arm), the `sqlite_async` key database
/// (its web arm does not compile against the resolved `sqlite3`), and the
/// GetIt DI. Native code keeps using `signal_crypto.dart`; this barrel is what
/// a web root imports. Its closure is held at zero forbidden libraries by the
/// resolved import-closure walks that reach it (`scripts/check_web_import_closure.dart`):
/// ARX Web's entry, `apps/arx_web/lib/main.dart`, and the engine's public
/// libraries (the `Web import closure of the ARX Web app (PRD-279J M0.3)` and
/// `Web import closure of arx_web_core (PRD-279J M0.3)` steps in
/// `ci-quality-gate.yml`). `scripts/web_compile_probes/web_messenger_core_probe.dart`
/// compiles it for dart2js and dart2wasm, but a compile alone does not reject
/// `dart:io` or `dart:isolate`.
library;

export 'package:pipe_log/pipe_log.dart';
export 'package:signal_crypto/src/facade/models/identity_change.dart';
export 'package:signal_crypto/src/persistence/common_sqlite_identity_change_store.dart'
    show CommonSqliteIdentityChangeStore, IdentityChangePersistenceException;
export 'package:signal_crypto/src/persistence/common_sqlite_operation_queue.dart' show CommonSqliteOperationQueue;

export 'src/codec/event_decode_rejected.dart';
export 'src/codec/group_message_frame.dart';
export 'src/codec/signal_codec.dart';
export 'src/constants.dart';
export 'src/facade/crypto_event_stream.dart';
export 'src/facade/crypto_key_manager.dart';
export 'src/facade/decrypt_failure_kind.dart';
export 'src/facade/encryption_policy.dart';
export 'src/facade/exceptions.dart';
export 'src/facade/models/pre_key_batch_payload.dart';
export 'src/facade/models/registration_key_payload.dart';
export 'src/facade/models/remote_pre_key_data.dart';
export 'src/facade/models/signed_pre_key_rotation_payload.dart';
export 'src/facade/pre_key_provider.dart';
export 'src/facade_impl/signal_crypto_event_stream.dart';
export 'src/facade_impl/signal_crypto_key_manager.dart';
export 'src/keys/identity_signatures.dart';
export 'src/keys/key_generator.dart';
export 'src/keys/pre_key_bundle_builder.dart';
export 'src/keys/signal_pre_key_bundle.dart';
export 'src/keys/registration_keys.dart';
export 'src/protocol/compression_service.dart';
export 'package:signal_crypto/src/protocol/decryption_result.dart';
export 'src/protocol/decryption_service.dart';
export 'src/protocol/encryption_service.dart';
export 'src/protocol/group_decryption_service.dart';
export 'src/protocol/group_encryption_service.dart';
export 'src/protocol/rust_signal_engine.dart';
export 'src/protocol/session_service.dart';
export 'src/protocol/skdm_service.dart';
export 'src/store/signal_identity_key_store.dart';
export 'src/store/signal_pre_key_store.dart';
export 'src/store/signal_protocol_store.dart';
export 'src/store/signal_sender_key_store.dart';
export 'src/store/signal_session_store.dart';
export 'src/store/signal_signed_pre_key_store.dart';
