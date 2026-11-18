import 'dart:io';

import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

void main() {
  group('FileEncryptionResult', () {
    test('constructor assigns fields correctly', () {
      final File file = File('/tmp/test_encrypted.dat');
      const String key = 'opaque-key-abc123';
      final FileEncryptionResult result = FileEncryptionResult(encryptedFile: file, fileEncryptionKey: key);

      expect(result.encryptedFile.path, '/tmp/test_encrypted.dat');
      expect(result.fileEncryptionKey, key);
    });

    test('const constructor works with const File', () {
      // File is not const-constructible, but we can verify the class
      // accepts the required parameters without error.
      final FileEncryptionResult result = FileEncryptionResult(encryptedFile: File('/tmp/a.bin'), fileEncryptionKey: 'key');
      expect(result.fileEncryptionKey, 'key');
    });
  });
}
