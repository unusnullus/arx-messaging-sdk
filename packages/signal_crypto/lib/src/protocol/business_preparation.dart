import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

import 'session_crypto_mutex.dart';

/// Business-only native outbox preparation acquires ALL persisted peer locks
/// in deterministic order before its one SQLite transaction. The callback may
/// use raw maintained SessionCipher + a transaction-scoped native store; it
/// must never call a public locking cipher service or perform network I/O.
/// Ordinary encrypt/decrypt paths are unchanged and share these same locks.
Future<T> runBusinessSignalPreparation<T>(Iterable<SignalProtocolAddress> recipients, Future<T> Function() operation) {
  sessionCryptoMutex.checkNotInGuardedOperation();
  final List<String> peers = recipients.map((SignalProtocolAddress value) => value.getName()).toSet().toList()..sort();
  if (peers.isEmpty) throw ArgumentError('Business recipients must not be empty');
  Future<T> acquire(int index) => index == peers.length ? operation() : sessionCryptoMutex.run(peers[index], () => acquire(index + 1));
  return acquire(0);
}
