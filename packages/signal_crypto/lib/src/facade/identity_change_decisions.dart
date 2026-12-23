import 'package:signal_crypto/signal_types.dart';

import 'models/identity_change.dart';

/// The durable replacement-identity store of one account
/// (`SqliteIdentityChangeStore` natively, `CommonSqliteIdentityChangeStore` in
/// browsers). Each call acquires the peer lock itself.
abstract interface class IdentityChangeDecisions {
  Future<IdentityChange?> observe(String peerId, IdentityKey candidate);
  Future<IdentityChange?> get(String peerId);
  Future<bool> accept(IdentityChange expected);
  Future<bool> reject(IdentityChange expected);
}
