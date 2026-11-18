import 'package:signal_crypto/src/persistence/cypher_key_entity.dart';
import 'package:test/test.dart';

/// PRD-SC-01 §B5 — `CypherKeyType.tryFromValue` is a defensive helper used
/// when reading rows whose discriminator might originate from an older
/// schema. The contract: a known wire value resolves to its enum, an
/// unknown value resolves to `null` (never throws).
void main() {
  group('CypherKeyType.tryFromValue', () {
    test('resolves every known wire value to the matching enum', () {
      expect(CypherKeyType.tryFromValue('IDENTITY'), equals(CypherKeyType.identity));
      expect(CypherKeyType.tryFromValue('SESSION'), equals(CypherKeyType.session));
      expect(CypherKeyType.tryFromValue('PRE_KEY'), equals(CypherKeyType.preKey));
      expect(CypherKeyType.tryFromValue('SIGNED_PRE_KEY'), equals(CypherKeyType.signedPreKey));
      expect(CypherKeyType.tryFromValue('SENDER_KEY'), equals(CypherKeyType.senderKey));
      expect(CypherKeyType.tryFromValue('IDENTITY_DECISION'), equals(CypherKeyType.identityDecision));
    });

    test('returns null for an unknown / legacy discriminator', () {
      expect(CypherKeyType.tryFromValue('legacy_unknown'), isNull);
      expect(CypherKeyType.tryFromValue(''), isNull);
    });

    test('is case-sensitive (lowercase wire values must NOT match)', () {
      expect(CypherKeyType.tryFromValue('identity'), isNull);
      expect(CypherKeyType.tryFromValue('Session'), isNull);
    });
  });
}
