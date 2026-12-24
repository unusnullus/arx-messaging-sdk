import 'signal_key_cipher.dart';
import 'signal_store_migration_types.dart';

export 'signal_store_migration_types.dart';

/// The web arm: a browser has no key store file to convert.
abstract final class SignalStoreMigrator {
  static Future<SignalStoreMigrationResult> migrate(
    String basePath,
    SignalKeyCipher cipher, {
    required SignalStoreLease acquireLease,
    Duration budget = const Duration(seconds: 10),
    bool Function()? isCancelled,
    void Function(SignalStoreMigrationStep step)? onStep,
  }) => throw UnsupportedError('SignalStoreMigrator needs a native platform.');

  static Future<bool> clearStaleFence(String basePath, {required SignalStoreLease acquireLease}) =>
      throw UnsupportedError('SignalStoreMigrator needs a native platform.');
}
