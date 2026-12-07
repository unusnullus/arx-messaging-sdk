/// The Signal value types the key stores, the codec and the host app exchange
/// (AM-1809): addresses, identity and EC keys, prekey and session records, the
/// prekey bundle, [Curve], and the protocol exceptions.
///
/// They keep the names and API of the Dart libsignal client 0.7.4 classes
/// they replace and read and write the same bytes (the 0x05-prefixed public
/// keys, libsignal's `IdentityKeyPairStructure`, `PreKeyRecordStructure` and
/// `SignedPreKeyRecordStructure`). Curve25519 and XEdDSA run in Rust
/// (`arx_signal_rust`); nothing here implements them.
library;

export 'src/types/curve.dart';
export 'src/types/direction.dart';
export 'src/types/ec_keys.dart';
export 'src/types/fingerprint.dart';
export 'src/types/identity_key.dart';
export 'src/types/key_records.dart';
export 'src/types/pre_key_bundle.dart';
export 'src/types/session_record.dart';
export 'src/types/signal_exceptions.dart';
export 'src/types/signal_protocol_address.dart';
