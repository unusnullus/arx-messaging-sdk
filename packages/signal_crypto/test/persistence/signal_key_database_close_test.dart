// AM-1859 — closing a keystore handle by path.
//
// `SecureMessengerDI.setUp` opens the keystore and lets the [SignalKeyDatabase]
// go out of scope; only its `dao` escapes. So no caller held a reference and
// `unregisterAll` is synchronous and could not await a close anyway — the
// handle lived in the static registry until the isolate died. That leak had two
// costs: every later suspend PASSIVE-checkpointed every DEPARTED account's
// keystore (extra App Group I/O inside the window the `0xdead10cc` mitigation
// exists to shrink), and account removal unlinked the file from under a live
// connection.
//
// [SignalKeyDatabase.closeForPath] is the missing primitive: it scopes a close
// to one account's file without the caller tracking instances. It is per
// isolate: the background FCM isolate keeps its own registry, so a foreground
// close cannot reach a handle opened there.
import 'dart:io';
import 'dart:math';

import 'package:signal_crypto/src/persistence/signal_key_database.dart';
import 'package:test/test.dart';

void main() {
  final List<SignalKeyDatabase> opened = <SignalKeyDatabase>[];

  Future<SignalKeyDatabase> open(String path) async {
    final SignalKeyDatabase db = await SignalKeyDatabase.open(path);
    opened.add(db);
    return db;
  }

  tearDown(() async {
    for (final SignalKeyDatabase db in opened) {
      try {
        await db.close();
      } catch (_) {
        // Already closed by the test under exercise.
      }
    }
    opened.clear();
  });

  test('path exposes the file the handle was opened against', () async {
    final String path = _tempDbPath();
    final SignalKeyDatabase db = await open(path);

    expect(db.path, path);
  });

  test('closeForPath closes the handle on that file and drops it from the live registry', () async {
    final String path = _tempDbPath();
    await open(path);
    final int before = SignalKeyDatabase.liveInstanceCount;

    final int closed = await SignalKeyDatabase.closeForPath(path);

    expect(closed, 1);
    expect(
      SignalKeyDatabase.liveInstanceCount,
      before - 1,
      reason: 'a handle left in the registry gets PASSIVE-checkpointed by every later suspend',
    );
  });

  test('closeForPath leaves handles on OTHER files open — it must not take the active account down', () async {
    final String departing = _tempDbPath();
    final String active = _tempDbPath();
    await open(departing);
    final SignalKeyDatabase stillLive = await open(active);

    final int closed = await SignalKeyDatabase.closeForPath(departing);

    expect(closed, 1);
    // Proof it is genuinely usable, not merely still registered.
    expect(await stillLive.dao.countPreKeys(), 0);
  });

  // Two handles on one file happen within a single isolate whenever a second
  // opener races the first. (It is NOT the FCM lightweight messenger: that runs
  // in the background isolate, whose `_live` static is a different object, so a
  // foreground close can never reach it.)
  test('closeForPath closes EVERY handle on the same file, not just the first', () async {
    final String path = _tempDbPath();
    await open(path);
    await open(path);

    final int closed = await SignalKeyDatabase.closeForPath(path);

    expect(closed, 2, reason: 'leaving one open would keep the file locked and the sidecars alive');
  });

  test('closeForPath on an unknown path is a no-op, not an error', () async {
    expect(await SignalKeyDatabase.closeForPath(_tempDbPath()), 0);
  });

  test('closeForPath ignores an empty path rather than closing in-memory handles', () async {
    // An in-memory database's `path` IS the empty string, so without the guard
    // an empty argument would sweep every one of them. Asserting only the
    // return value of `closeForPath('')` with nothing open proves nothing —
    // there has to be a handle it could wrongly match.
    await open('');
    final int live = SignalKeyDatabase.liveInstanceCount;

    expect(await SignalKeyDatabase.closeForPath(''), 0);
    expect(SignalKeyDatabase.liveInstanceCount, live, reason: 'the in-memory handle must survive');
  });

  test('closeForPath is idempotent — a second call finds nothing left', () async {
    final String path = _tempDbPath();
    await open(path);

    expect(await SignalKeyDatabase.closeForPath(path), 1);
    expect(await SignalKeyDatabase.closeForPath(path), 0);
  });
}

String _tempDbPath() {
  final int stamp = DateTime.now().microsecondsSinceEpoch;
  final int rand = Random().nextInt(100000);
  return '${Directory.systemTemp.path}/signal_key_close_${stamp}_$rand.db';
}
