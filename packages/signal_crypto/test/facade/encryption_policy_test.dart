import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

void main() {
  group('EncryptionPolicy', () {
    test('shouldEncrypt returns false for plaintext event types', () {
      const EncryptionPolicy policy = EncryptionPolicy(plaintextEventTypes: <String>{'message_ack', 'seen_message'});

      expect(policy.shouldEncrypt('message_ack'), isFalse);
      expect(policy.shouldEncrypt('seen_message'), isFalse);
    });

    test('shouldEncrypt returns true for types not in the set', () {
      const EncryptionPolicy policy = EncryptionPolicy(plaintextEventTypes: <String>{'message_ack'});

      expect(policy.shouldEncrypt('direct_message'), isTrue);
      expect(policy.shouldEncrypt('file_metadata'), isTrue);
      expect(policy.shouldEncrypt('group_message'), isTrue);
    });

    test('empty policy encrypts everything', () {
      const EncryptionPolicy policy = EncryptionPolicy(plaintextEventTypes: <String>{});

      expect(policy.shouldEncrypt('message_ack'), isTrue);
      expect(policy.shouldEncrypt('direct_message'), isTrue);
      expect(policy.shouldEncrypt('anything'), isTrue);
    });

    test('caller-provided plaintext set is respected', () {
      const EncryptionPolicy policy = EncryptionPolicy(plaintextEventTypes: <String>{'seen_message', 'chat_typing'});

      expect(policy.shouldEncrypt('seen_message'), isFalse);
      expect(policy.shouldEncrypt('chat_typing'), isFalse);
      expect(policy.shouldEncrypt('direct_message'), isTrue);
      expect(policy.shouldEncrypt('message_ack'), isTrue);
    });
  });
}
