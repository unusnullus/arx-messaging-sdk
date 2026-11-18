/// Key management, file crypto, and opaque DTOs.
///
/// Imported only by `signal_secure_messenger` adapter layer.
/// Application code never imports this barrel.
library;

export 'package:pipe_log/pipe_log.dart';

// Key management facade
export 'src/facade/crypto_key_manager.dart';
export 'src/facade_impl/signal_crypto_key_manager.dart';

// File crypto facade
export 'src/facade/file_crypto_service.dart';
export 'src/facade_impl/signal_file_crypto_service.dart';

// Event stream implementation
export 'src/facade_impl/signal_crypto_event_stream.dart';

// Pre-key provider interface (app implements via HTTP)
export 'src/facade/pre_key_provider.dart';

// Opaque DTOs
export 'src/facade/models/encrypted_file_result.dart';
export 'src/facade/models/pre_key_batch_payload.dart';
export 'src/facade/models/registration_key_payload.dart';
export 'src/facade/models/remote_pre_key_data.dart';
export 'src/facade/models/signed_pre_key_rotation_payload.dart';
