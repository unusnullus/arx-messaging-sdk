import 'dart:io';
import 'dart:math';

import 'package:signal_crypto/src/persistence/signal_key_database.dart';

/// Creates a [SignalKeyDatabase] backed by a temp file, suitable for tests.
///
/// The caller should call [close] and optionally delete the file in tearDown.
Future<SignalKeyDatabase> openTestDatabase() async {
  final String path = _tempDbPath();
  return SignalKeyDatabase.open(path);
}

String _tempDbPath() {
  final int stamp = DateTime.now().microsecondsSinceEpoch;
  final int rand = Random().nextInt(100000);
  return '${Directory.systemTemp.path}/signal_test_${stamp}_$rand.db';
}
