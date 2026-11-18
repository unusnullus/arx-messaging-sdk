import 'dart:convert';

import 'package:test/test.dart';

import '../../tools/utils/test_account_pool.dart';

void main() {
  const String key = '4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318';
  const String token = 'ab12000000000000000000000000000000000000000000000000000000000000';

  group('parseTestAccountPool (AM-3361)', () {
    test('null or blank is an empty pool', () {
      expect(parseTestAccountPool(null), isEmpty);
      expect(parseTestAccountPool('  '), isEmpty);
    });

    test('reads each account and derives its address', () {
      final List<TestAccount> pool = parseTestAccountPool(
        jsonEncode(<Map<String, String>>[
          <String, String>{'private_key': key, 'installation_token': token},
        ]),
      );

      expect(pool, hasLength(1));
      expect(pool.single.installationToken, token);
      expect(pool.single.publicAddress, '0x2c7536E3605D9C16a7a3D7b1898e529396a65c23');
    });

    test('a malformed entry is refused without echoing its values', () {
      expect(
        () => parseTestAccountPool(
          jsonEncode(<Map<String, String>>[
            <String, String>{'private_key': 'secret-but-short', 'installation_token': token},
          ]),
        ),
        throwsA(isA<FormatException>().having((FormatException e) => e.message, 'message', isNot(contains('secret-but-short')))),
      );
      expect(() => parseTestAccountPool('{"private_key": "x"}'), throwsFormatException);
      expect(() => parseTestAccountPool('not json'), throwsFormatException);
    });

    test('the same wallet twice is refused', () {
      final Map<String, String> entry = <String, String>{'private_key': key, 'installation_token': token};
      expect(() => parseTestAccountPool(jsonEncode(<Map<String, String>>[entry, entry])), throwsFormatException);
    });

    test('toString never prints the key', () {
      expect(const TestAccount(privateKey: key, installationToken: token).toString(), isNot(contains(key)));
    });
  });
}
