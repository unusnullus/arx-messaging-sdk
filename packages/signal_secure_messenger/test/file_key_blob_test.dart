// The file-key codec (PRD-279K X3.1a, AM-3152): a known-answer test over
// both of the blob's forms, the cases native's legacy fallback takes and the
// ones it refuses, and the lift held to the code it was lifted from.
//
// Every expected blob here was computed outside Dart (Python's base64 and
// json, separators without spaces), so a change to the codec cannot move the
// test's expectations with it.
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:signal_secure_messenger/file_key_blob.dart';
import 'package:test/test.dart';

final Uint8List _key = Uint8List.fromList(List<int>.generate(32, (int i) => i));
final Uint8List _iv = Uint8List.fromList(List<int>.generate(12, (int i) => i + 100));
final Uint8List _tag = Uint8List.fromList(List<int>.generate(16, (int i) => i + 200));

/// `base64(utf8('{"k":…,"i":…,"a":…}'))` of [_key], [_iv] and [_tag].
const String _kJsonBlob =
    'eyJrIjoiQUFFQ0F3UUZCZ2NJQ1FvTERBME9EeEFSRWhNVUZSWVhHQmthR3h3ZEhoOD0iLCJpIjoiWkdWbVoyaHBhbXRzYlc1diIsImEiOiJ5TW5LeTh6TnpzL1Ew' // gitleaks:allow — inert test fixture: the KAT's blob, base64 of {"k":…, a Grafana key's prefix
    'ZExUMU5YVzF3PT0ifQ==';

/// The JSON text inside [_kJsonBlob].
const String _kJsonText = '{"k":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=","i":"ZGVmZ2hpamtsbW5v","a":"yMnKy8zNzs/Q0dLT1NXW1w=="}';

/// `base64(key ‖ iv ‖ tag)` of [_key], [_iv] and [_tag]: the legacy form.
const String _kLegacyBlob = 'AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh9kZWZnaGlqa2xtbm/IycrLzM3Oz9DR0tPU1dbX';

String _blobOfText(String text) => base64Encode(utf8.encode(text));

String _bytesOf(FileKeyMaterial material) => '${material.key} ${material.iv} ${material.authTag}';

String _expectedLegacy(List<int> bytes) => '${bytes.sublist(0, 32)} ${bytes.sublist(32, 44)} ${bytes.sublist(44)}';

void main() {
  group('the JSON form, which native writes since PRD-50G', () {
    test('encodes the key, the IV and the tag as the known blob, its JSON keys k, i and a in that order', () {
      final String blob = encodeFileKeyBlob(FileKeyMaterial(key: _key, iv: _iv, authTag: _tag));
      expect(blob, _kJsonBlob);
      expect(utf8.decode(base64Decode(blob)), _kJsonText);
    });

    test('decodes the known blob to its bytes', () {
      final FileKeyMaterial material = decodeFileKeyBlob(_kJsonBlob);
      expect(material.key, _key);
      expect(material.iv, _iv);
      expect(material.authTag, _tag);
    });

    test('reads its values by key: another order, and a key it does not know, read the same', () {
      expect(
        _bytesOf(
          decodeFileKeyBlob(
            _blobOfText(
              '{"a":"yMnKy8zNzs/Q0dLT1NXW1w==","x":"ignored","i":"ZGVmZ2hpamtsbW5v","k":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}',
            ),
          ),
        ),
        '$_key $_iv $_tag',
      );
    });

    test('checks no length: a value of any length is read as it is, for the cipher to refuse', () {
      final FileKeyMaterial material = decodeFileKeyBlob(_blobOfText('{"k":"AQID","i":"","a":"BA=="}'));
      expect(_bytesOf(material), '[1, 2, 3] [] [4]');
    });
  });

  group('the legacy form, key ‖ IV ‖ tag, which the pre-PRD-50G path wrote', () {
    test('decodes the known legacy blob to its bytes', () {
      final FileKeyMaterial material = decodeFileKeyBlob(_kLegacyBlob);
      expect(material.key, _key);
      expect(material.iv, _iv);
      expect(material.authTag, _tag);
    });

    test('takes exactly 44 bytes, its tag empty, and refuses 43 with the JSON read\'s error', () {
      final List<int> bytes44 = List<int>.generate(44, (int i) => i);
      expect(base64Encode(bytes44), 'AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKis=');
      expect(_bytesOf(decodeFileKeyBlob('AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKis=')), _expectedLegacy(bytes44));
      expect(() => decodeFileKeyBlob('AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKg=='), throwsFormatException);
    });

    test('reads a longer tag whole: the tag is the rest of the bytes', () {
      final List<int> bytes = List<int>.generate(70, (int i) => 255 - i);
      expect(_bytesOf(decodeFileKeyBlob(base64Encode(bytes))), _expectedLegacy(bytes));
    });

    test('is read whenever the JSON read fails and the bytes are at least 44 long', () {
      // Bytes that are not UTF-8.
      final List<int> notUtf8 = List<int>.filled(50, 0xff);
      expect(_bytesOf(decodeFileKeyBlob('//////////////////////////////////////////////////////////////////8=')), _expectedLegacy(notUtf8));
      // JSON that is not an object.
      const String array = '[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19]';
      expect(
        _bytesOf(decodeFileKeyBlob('WzAsMSwyLDMsNCw1LDYsNyw4LDksMTAsMTEsMTIsMTMsMTQsMTUsMTYsMTcsMTgsMTld')),
        _expectedLegacy(utf8.encode(array)),
      );
      // An object with a value missing: the JSON text itself is read as the legacy bytes.
      const String missing = '{"k":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=","i":"ZGVmZ2hpamtsbW5v"}';
      const String missingBlob =
          'eyJrIjoiQUFFQ0F3UUZCZ2NJQ1FvTERBME9EeEFSRWhNVUZSWVhHQmthR3h3ZEhoOD0iLCJpIjoiWkdWbVoyaHBhbXRzYlc1diJ9'; // gitleaks:allow — inert test fixture: the KAT's blob, base64 of {"k":…, a Grafana key's prefix
      expect(_bytesOf(decodeFileKeyBlob(missingBlob)), _expectedLegacy(utf8.encode(missing)));
      // A value that is not a string, and one that is not base64.
      const String notString = '{"k":12345678901234567890,"i":"ZGVmZ2hpamtsbW5v","a":"yMnKy8zNzs/Q0dLT1NXW1w=="}';
      expect(_bytesOf(decodeFileKeyBlob(_blobOfText(notString))), _expectedLegacy(utf8.encode(notString)));
      const String notBase64 = '{"k":"not base64!","i":"ZGVmZ2hpamtsbW5v","a":"yMnKy8zNzs/Q0dLT1NXW1w=="}';
      expect(_bytesOf(decodeFileKeyBlob(_blobOfText(notBase64))), _expectedLegacy(utf8.encode(notBase64)));
    });
  });

  group('refused', () {
    test('a blob that is not base64 throws its FormatException, before either read', () {
      expect(() => decodeFileKeyBlob('not base64!'), throwsFormatException);
    });

    test("under 44 bytes, the JSON read's own error is rethrown", () {
      // Not JSON: jsonDecode's FormatException.
      expect(() => decodeFileKeyBlob(base64Encode(List<int>.generate(30, (int i) => i))), throwsFormatException);
      expect(() => decodeFileKeyBlob(''), throwsFormatException);
      // JSON, not an object: the cast's TypeError.
      expect(() => decodeFileKeyBlob(_blobOfText('[1]')), throwsA(isA<TypeError>()));
      // An object with no values: the null cast's TypeError.
      expect(() => decodeFileKeyBlob(_blobOfText('{}')), throwsA(isA<TypeError>()));
    });
  });

  group('the lift', () {
    // FileEncryptionServiceImpl's two methods as they stood before the lift
    // (packages/signal_secure_messenger/lib/src/adapters/file_encryption_service_impl.dart
    // at 3f5e46b71), their EncryptedFileResult a record: what the codec must
    // keep reading and writing, byte for byte and error for error.
    String preLiftSerialize(Uint8List key, Uint8List iv, Uint8List authTag) {
      final Map<String, String> map = <String, String>{'k': base64Encode(key), 'i': base64Encode(iv), 'a': base64Encode(authTag)};
      return base64Encode(utf8.encode(jsonEncode(map)));
    }

    ({Uint8List key, Uint8List iv, Uint8List authTag}) preLiftDeserialize(String opaqueKey) {
      final List<int> rawBytes = base64Decode(opaqueKey);
      try {
        final Map<String, dynamic> map = jsonDecode(utf8.decode(rawBytes)) as Map<String, dynamic>;
        return (key: base64Decode(map['k'] as String), iv: base64Decode(map['i'] as String), authTag: base64Decode(map['a'] as String));
      } catch (_) {
        if (rawBytes.length >= 44) {
          return (
            key: Uint8List.fromList(rawBytes.sublist(0, 32)),
            iv: Uint8List.fromList(rawBytes.sublist(32, 44)),
            authTag: Uint8List.fromList(rawBytes.sublist(44)),
          );
        }
        rethrow;
      }
    }

    String outcome(Object? Function() read) {
      try {
        final Object? value = read();
        if (value is FileKeyMaterial) {
          return _bytesOf(value);
        }
        final ({Uint8List key, Uint8List iv, Uint8List authTag}) record = value! as ({Uint8List key, Uint8List iv, Uint8List authTag});
        return '${record.key} ${record.iv} ${record.authTag}';
      } catch (error) {
        return 'throws ${error.runtimeType}';
      }
    }

    test('writes what the pre-lift code wrote, for keys of every length the corpus holds', () {
      for (final int length in <int>[0, 1, 12, 16, 32, 64]) {
        final Uint8List bytes = Uint8List.fromList(List<int>.generate(length, (int i) => (i * 37 + length) % 256));
        expect(
          encodeFileKeyBlob(FileKeyMaterial(key: bytes, iv: _iv, authTag: bytes)),
          preLiftSerialize(bytes, _iv, bytes),
          reason: 'length $length',
        );
      }
    });

    test('reads every blob of the corpus as the pre-lift code read it, or throws the same error', () {
      final List<String> corpus = <String>[
        _kJsonBlob,
        _kLegacyBlob,
        'AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKis=',
        'AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKg==',
        '//////////////////////////////////////////////////////////////////8=',
        'WzAsMSwyLDMsNCw1LDYsNyw4LDksMTAsMTEsMTIsMTMsMTQsMTUsMTYsMTcsMTgsMTld',
        'eyJrIjoiQUFFQ0F3UUZCZ2NJQ1FvTERBME9EeEFSRWhNVUZSWVhHQmthR3h3ZEhoOD0iLCJpIjoiWkdWbVoyaHBhbXRzYlc1diJ9', // gitleaks:allow — inert test fixture: the KAT's blob, base64 of {"k":…, a Grafana key's prefix
        _blobOfText('{"k":"AQID","i":"","a":"BA=="}'),
        _blobOfText('{"k":1,"i":"ZGVmZ2hpamtsbW5v","a":"yMnKy8zNzs/Q0dLT1NXW1w=="}'),
        _blobOfText('[1]'),
        _blobOfText('{}'),
        base64Encode(List<int>.generate(30, (int i) => i)),
        base64Encode(List<int>.generate(70, (int i) => 255 - i)),
        '',
        'not base64!',
      ];
      for (final String blob in corpus) {
        expect(outcome(() => decodeFileKeyBlob(blob)), outcome(() => preLiftDeserialize(blob)), reason: blob);
      }
    });
  });

  test('the public library and its source import dart:convert and dart:typed_data alone, so a browser can import it', () {
    final RegExp directive = RegExp(r'''^(?:import|export)\s+'([^']+)'.*$''', multiLine: true);
    List<String> uris(String path) => <String>[
      for (final RegExpMatch m in directive.allMatches(File(path).readAsStringSync())) m.group(1)!,
    ];
    expect(uris('lib/file_key_blob.dart'), <String>['src/file_key_blob.dart']);
    expect(uris('lib/src/file_key_blob.dart'), <String>['dart:convert', 'dart:typed_data']);
  });
}
