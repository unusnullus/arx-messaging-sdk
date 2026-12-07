import 'dart:typed_data';

/// Key type discriminator stored alongside each key record.
enum CypherKeyType {
  identity('IDENTITY'),
  session('SESSION'),
  preKey('PRE_KEY'),
  signedPreKey('SIGNED_PRE_KEY'),
  /// Retired (AM-1809): Sender Keys were removed. Existing rows stay in the
  /// table (no migration); nothing reads or writes them any more. The value is
  /// kept so those rows still parse.
  senderKey('SENDER_KEY'),

  /// AM-1809 — one-time Kyber prekey (libsignal `KyberPreKeyRecord`), id = the
  /// Kyber prekey id. Deleted when an incoming PQXDH message consumes it.
  kyberPreKey('KYBER_PRE_KEY'),

  /// AM-1809 — Kyber last-resort prekey, same record format and id space as
  /// [kyberPreKey]. Served when the one-time keys run out; never consumed.
  kyberLastResort('KYBER_LAST_RESORT'),

  /// AM-1809 — one row (id [kSignalEngineMarkerId]) written the first time the
  /// Rust engine stores a record: from then on the database may hold records
  /// the Dart libsignal client 0.7.4 cannot read (Kyber keys, SPQR state).
  engineMarker('ENGINE'),

  /// AM-1809 — one row (id [kSignalKeyRotationMarkerId]) while a signed-prekey
  /// rotation is staged: its new keys are stored, the server's answer is not
  /// known yet.
  keyRotation('KEY_ROTATION'),
  // Public-key decision metadata; shares the account/key wipe boundary.
  identityDecision('IDENTITY_DECISION');

  final String value;
  const CypherKeyType(this.value);

  /// Returns the [CypherKeyType] whose [value] matches [raw], or `null` if
  /// [raw] is not a known discriminator (e.g. a stale value from a legacy DB).
  static CypherKeyType? tryFromValue(String raw) {
    for (final CypherKeyType t in values) {
      if (t.value == raw) {
        return t;
      }
    }
    return null;
  }
}

/// Row id of the [CypherKeyType.engineMarker] row.
const String kSignalEngineMarkerId = '__engine__';

/// Row id of the [CypherKeyType.keyRotation] row.
const String kSignalKeyRotationMarkerId = '__rotation__';

/// Value of the engine marker row: the library and version that first wrote
/// records Dart 0.7.4 cannot read.
const String kSignalEngineMarkerValue = 'libsignal-rust/0.74.1';

/// A single key record persisted in the CypherKey table.
class CypherKeyEntity {
  final String id;
  final CypherKeyType type;
  final Uint8List key;

  const CypherKeyEntity({required this.id, required this.type, required this.key});
}
