import 'dart:io';

import 'package:signal_secure_messenger/signal_secure_messenger.dart';
import 'package:test/test.dart';

import '../../utils/sec_bootstrap.dart';
import 'live_integration_config.dart';

void main() {
  final LiveIntegrationConfig config = LiveIntegrationConfig.fromEnvironment();

  test(
    'live: register via SecSendBootstrap and reach Pusher connected state',
    () async {
      final Directory tempDir = await Directory.systemTemp.createTemp('signal_secure_messenger_integration_');
      final String dbPath = '${tempDir.path}/events.sqlite';

      SecSendSession? session;
      try {
        session = await SecSendBootstrap(
          config: config.toSecSendConfig(dbPath: dbPath),
          log: config.verboseLogs ? (String m) => stdout.writeln('[integration] $m') : (_) {},
        ).run();

        expect(session.publicAddress, isNotEmpty);
        expect(session.username, isNotEmpty);

        final SecureMessenger messenger = session.messenger;
        await messenger.start();
        await messenger.waitForConnection(timeout: Duration(seconds: config.connectionTimeoutSeconds));

        expect(
          messenger.connectionState,
          CommPipeConnectionState.connected,
          reason: 'Pusher / inbound path should be connected after waitForConnection',
        );

        await messenger.shutdown();
        messenger.dispose();
        await session.onDispose();
        session = null;
      } finally {
        if (session != null) {
          try {
            await session.messenger.shutdown();
            session.messenger.dispose();
            await session.onDispose();
          } catch (_) {
            // ignore teardown errors
          }
        }
        if (await tempDir.exists()) {
          await tempDir.delete(recursive: true);
        }
      }
    },
    skip: config.skipUnlessEnabled,
    timeout: const Timeout(Duration(minutes: 4)),
  );
}
