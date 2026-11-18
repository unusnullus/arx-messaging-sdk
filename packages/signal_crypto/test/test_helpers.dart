import 'dart:io';
import 'dart:math';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart' hide InMemorySenderKeyStore;
import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:signal_crypto/testing.dart';

/// Creates a [SignalKeyDatabase] backed by a temp file, suitable for tests.
///
/// The caller should call [close] and optionally delete the file in tearDown.
Future<SignalKeyDatabase> openTestDatabase() async {
  final String path = _tempDbPath();
  return SignalKeyDatabase.open(path);
}

/// Builds a real, non-empty [SenderKeyRecord] for [name] by running a group
/// session builder against a throwaway in-memory store.
///
/// Store round-trip tests need realistic ratcheting key material rather than an
/// empty `SenderKeyRecord()`; this mirrors how libsignal's own group tests seed
/// a sender key.
Future<SenderKeyRecord> buildPopulatedSenderKeyRecord(SenderKeyName name) async {
  final InMemorySenderKeyStore seed = InMemorySenderKeyStore();
  await GroupSessionBuilder(seed).create(name);
  return seed.loadSenderKey(name);
}

String _tempDbPath() {
  final int stamp = DateTime.now().microsecondsSinceEpoch;
  final int rand = Random().nextInt(100000);
  return '${Directory.systemTemp.path}/signal_test_${stamp}_$rand.db';
}
