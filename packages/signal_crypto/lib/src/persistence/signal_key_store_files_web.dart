import 'signal_key_cipher.dart';
import 'signal_key_store_paths.dart';

// The web arm of the store's file operations: a browser has no key store file,
// and answering "not there" could make a caller create one.

Never _unsupported() => throw UnsupportedError('The Signal key store files need a native platform.');

bool storeFileExists(String path) => _unsupported();

bool storeDirectoryExists(String path) => _unsupported();

int storeFileLength(String path) => _unsupported();

bool storeFileHasBytes(String path) => _unsupported();

void checkPlaintextStore(SignalKeyStorePaths paths) => _unsupported();

void checkCipherAvailable(SignalKeyCipher cipher) => _unsupported();

void checkEncryptedStore(SignalKeyStorePaths paths, SignalKeyCipher cipher) => _unsupported();

void retireBaseStore(SignalKeyStorePaths paths) => _unsupported();

void deleteStoreFile(String path) => _unsupported();
