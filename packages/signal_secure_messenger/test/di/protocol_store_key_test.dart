import 'dart:ffi';
import 'dart:io';
import 'dart:typed_data';

import 'package:get_it/get_it.dart';
import 'package:signal_crypto/testing.dart';
import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:sqlite3/open.dart';
import 'package:sqlite3/sqlite3.dart';
import 'package:test/test.dart';

import '../fakes/transport_fakes.dart';
import '../fixtures/test_event_types.dart';

final String? _library = Platform.environment['ARX_TEST_SQLCIPHER_LIB'];

void _useSqlCipher() {
  final String? library = _library;
  if (library != null) {
    open.overrideForAll(() => DynamicLibrary.open(library));
  }
}

/// AM-5081 — the protocol store key does not key the event store.
void main() {
  _useSqlCipher();
  setUpAll(ensureSignalRustLoaded);

  test(
    'protocolStoreEncryptionKey encrypts signal_keys alone',
    () async {
      final Directory dir = Directory.systemTemp.createTempSync('protocol_store_key_');
      final GetIt locator = GetIt.asNewInstance();
      addTearDown(() async {
        locator<SecureMessenger>().dispose();
        await SignalKeyDatabase.closeForPath('${dir.path}/signal_keys.db');
        await locator.reset();
        dir.deleteSync(recursive: true);
      });

      await SecureMessengerDI.register(
        locator,
        appEventTypeRegistry: kTestEventTypeRegistry,
        inboundTransport: FakeInboundTransport(),
        outboundTransport: FakeOutboundTransport(),
        eventStoreDbPath: '${dir.path}/events.db',
        protocolStoreDbPath: '${dir.path}/signal_keys.db',
        fetchPreKeys: (String _) async => throw UnimplementedError(),
        uploadPreKeys: (PreKeyBatchPayload _) async {},
        config: SecureMessengerConfig(
          protocolStoreEncryptionKey: SignalKeyCipher(key: Uint8List(32), salt: Uint8List(16), setUpIsolate: _useSqlCipher),
          createProtocolStoreIfMissing: true,
        ),
      );

      expect(SignalKeyStorePaths('${dir.path}/signal_keys.db').kind, SignalKeyStoreKind.encrypted);
      final Database events = sqlite3.open('${dir.path}/events.db', mode: OpenMode.readWrite);
      addTearDown(events.dispose);
      expect(events.select('SELECT count(*) FROM sqlite_master').first.columnAt(0), greaterThan(0));
    },
    skip: _library == null ? 'SKIPPED: no SQLCipher library. Set ARX_TEST_SQLCIPHER_LIB.' : null,
  );
}
