import 'dart:async';
import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart';
import 'package:comm_pipe/src/store/impl/file_sync.dart' show syncFileForTest;
import 'package:test/test.dart';

import 'fixtures/test_event_types.dart';
import 'helpers.dart';

/// AM-5689 — once a pipe is shut down its files are free: the app deletes them when an account goes, and Windows deletes no file that is
/// still open.
void main() {
  late Directory folder;
  late EventStoreSqlite store;
  late CommPipe pipe;
  late Completer<void> begun;

  Future<void> open(Future<void> Function() host) async {
    begun = Completer<void>();
    store = await EventStoreSqlite.open(
      dbPath: '${folder.path}/events.db',
      clock: SystemClock(),
      registry: kTestEventTypeRegistry,
      beforeWriteThrough: () {
        if (!begun.isCompleted) begun.complete();
        return host();
      },
    );
    pipe = CommPipe(
      store: store,
      transports: TransportBundle(inbound: MockInboundTransport(), outbound: MockOutboundTransport()),
      registry: kTestEventTypeRegistry,
    );
    await pipe.start();
  }

  setUp(() => folder = Directory.systemTemp.createTempSync('comm_pipe_open_files_'));
  tearDown(() {
    if (folder.existsSync()) folder.deleteSync(recursive: true);
  });

  test('the folder can be deleted right after, also when a sync was under way', () async {
    for (int round = 0; round < 3; round++) {
      folder.createSync();
      final File chats = File('${folder.path}/chats.db-wal')..writeAsBytesSync(List<int>.filled(16 << 20, round));
      await open(() => syncFile(chats.path));
      await pipe.confirmInboundCommitted('e$round');
      await begun.future;
      await pipe.shutdown();
      folder.deleteSync(recursive: true);
      expect(folder.existsSync(), isFalse);
    }
  });

  group('a shutdown', () {
    setUp(() => syncFileForTest = (_) async {});
    tearDown(() => syncFileForTest = null);

    test('waits for the sync under way, whatever comes of it', () async {
      final Completer<void> syncing = Completer<void>();
      await open(() => syncing.future);
      unawaited(store.writeThrough().catchError((Object _) {}));
      bool isDown = false;
      final Future<void> down = pipe.shutdown().then((_) => isDown = true);
      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(isDown, isFalse);
      syncing.completeError(StateError('full'));
      await down.timeout(const Duration(seconds: 1));
    });

    test('is not held up for longer than its grace', () async {
      await open(() => Completer<void>().future);
      unawaited(store.writeThrough());
      await pipe.shutdown(grace: const Duration(milliseconds: 50)).timeout(const Duration(seconds: 2));
      expect(() => store.debugReadWalAutocheckpoint(), throwsA(anything), reason: 'it is closed all the same');
    });

    test('begins no sync any more for what was confirmed just before, also while it waits for another', () async {
      int syncs = 0;
      await open(() {
        syncs++;
        return Future<void>.delayed(const Duration(milliseconds: 1300));
      });
      final Future<void> other = store.writeThrough();
      await pipe.confirmInboundCommitted('e');
      await pipe.shutdown();
      await other;
      expect(syncs, 1);
    });
  });
}
