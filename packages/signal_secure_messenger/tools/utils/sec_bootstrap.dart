import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' as cp;
import 'package:comm_pipe/src/time/clock.dart';
import 'package:comm_pipe/src/time/impl/system_clock.dart';
import 'package:signal_crypto/signal_crypto.dart' show SignalKeyDatabase, SignalKeyGenerator, SqliteProtocolStore;
import 'package:signal_secure_messenger/signal_secure_messenger.dart';

import 'package:signal_secure_messenger/src/utils/pre_key_http_client.dart';
import 'package:signal_secure_messenger/src/utils/registration_http_client.dart';

import 'sec_config.dart';
import 'tool_event_types.dart';

ComponentLogConfig _componentLog(String source, LogLevel maxLevel) {
  return ComponentLogConfig(
    maxLevel: maxLevel,
    onLog: (LogLevel level, String message) {
      stdoutWritelnLong('[secure_comm][$source][${level.name}] $message');
    },
  );
}

/// Holds the access token, shared by closures across transports and clients.
class AuthState {
  String accessToken = '';
}

/// Result of a successful bootstrap: a connected [SecureMessenger] with
/// all associated resources.
class SecSendSession {
  final SecureMessenger messenger;
  final PreKeyHttpClient preKeyClient;
  final RegistrationHttpClient registrationClient;
  final SignalKeyDatabase keyDatabase;
  final String publicAddress;
  final String username;
  final String accessToken;
  final Future<void> Function() onDispose;

  const SecSendSession({
    required this.messenger,
    required this.preKeyClient,
    required this.registrationClient,
    required this.keyDatabase,
    required this.publicAddress,
    required this.username,
    required this.accessToken,
    required this.onDispose,
  });
}

typedef BootstrapLogFn = void Function(String message);

/// Orchestrates user registration and [SecureMessenger] construction.
///
/// Steps:
/// 1. Create mutable [AuthState]
/// 2. Generate wallet via [cp.WalletRegistrationUtil.resolveWallet]
/// 3. Generate [IdentityKeyPair] for Signal Protocol
/// 4. Open [SignalKeyDatabase] and create [SqliteProtocolStore]
/// 5. Create [PreKeyHttpClient] and [RegistrationHttpClient]
/// 6. Build inbound/outbound transports with auth provider closures
/// 7. Open [cp.EventStoreSqlite]
/// 8. Create [SecureMessenger] via factory
/// 9. [SecureMessenger.generateRegistrationFields] → crypto fields
/// 10. [RegistrationHttpClient.register] → accessToken, username
/// 11. Update [AuthState] with the obtained token
/// 12. [SecureMessenger.onRegistrationConfirmed] with wallet public address
class SecSendBootstrap {
  final SecSendConfig config;
  final BootstrapLogFn _log;

  const SecSendBootstrap({required this.config, required BootstrapLogFn log}) : _log = log;

  Future<SecSendSession> run() async {
    final AuthState auth = AuthState();

    // 1. Wallet
    _log('generating wallet...');
    final cp.WalletRegistrationUtil walletUtil = const cp.WalletRegistrationUtil();
    final cp.WalletIdentity wallet = await walletUtil.resolveWallet(generateWallet: true);
    _log('wallet=${wallet.publicAddress}');

    // 2. Signal Protocol store (persistent SQLite)
    final SignalKeyGenerator keyGen = SignalKeyGenerator();
    final File keyDbFile = File(config.keyDbPath);
    if (await keyDbFile.exists()) {
      await keyDbFile.delete();
    }
    final SignalKeyDatabase keyDb = await SignalKeyDatabase.open(config.keyDbPath);
    final SqliteProtocolStore protocolStore = SqliteProtocolStore(dao: keyDb.dao, localRegistrationId: 0);
    await protocolStore.setLocalIdentityKeyPair(await keyGen.generateIdentityKeyPair());

    // 3. HTTP clients
    final Uri baseUri = Uri.parse(config.baseUrl);
    final PreKeyHttpClient preKeyClient = PreKeyHttpClient(baseUri: baseUri, accessTokenProvider: () async => auth.accessToken);
    final RegistrationHttpClient registrationClient = RegistrationHttpClient(
      baseUri: baseUri,
      apiUserAgentPrefix: config.apiUserAgentPrefix,
      appVersion: config.appVersion,
      buildNumber: config.buildNumber,
      mtlsSecret: config.mtlsSecret,
    );

    // 4. Transports
    final String channelName = config.resolveChannelName(wallet.publicAddress);
    final LogLevel logLevel = config.maxLogLevel;

    final cp.PusherProtocolInboundTransport inboundTransport = cp.PusherProtocolInboundTransport.fromPusherChannels(
      config: cp.PusherInboundTransportConfig(registry: kToolEventTypeRegistry),
      runtimeConfig: cp.PusherChannelsRuntimeConfig(
        scheme: config.scheme,
        host: config.host,
        port: config.port,
        key: config.pusherKey,
        channelName: channelName,
        isPrivateChannel: true,
        authEndpoint: Uri.parse(config.authEndpoint),
        authBearerTokenProvider: () => auth.accessToken,
        activityTimeout: Duration(milliseconds: config.activityTimeoutMs),
        pongTimeout: Duration(milliseconds: config.pongTimeoutMs),
        onLog: _componentLog('rx', logLevel).resolve(),
      ),
    );

    final cp.HttpBatchOutboundTransport outboundTransport = cp.HttpBatchOutboundTransport(
      config: cp.HttpBatchOutboundTransportConfig(
        registry: kToolEventTypeRegistry,
        endpoint: Uri.parse(config.outboundEndpoint),
        timeout: const Duration(seconds: 10),
        headersProvider: () => <String, String>{if (auth.accessToken.isNotEmpty) 'authorization': 'Bearer ${auth.accessToken}'},
        onLog: _componentLog('tx', logLevel).resolve(),
      ),
    );

    // 5. Event store
    final File dbFile = File(config.dbPath);
    if (await dbFile.exists()) {
      await dbFile.delete();
    }

    final Clock clock = SystemClock();
    final cp.EventStoreSqlite store = await cp.EventStoreSqlite.open(
      dbPath: config.dbPath,
      registry: kToolEventTypeRegistry,
      clock: clock,
      onLog: _componentLog('store', logLevel).resolve(),
    );

    // 6. SecureMessenger — explicit per-component logging via SecureMessengerLogConfig
    final SecureMessenger messenger = await SecureMessengerFactory.create(
      appEventTypeRegistry: kToolEventTypeRegistry,
      inboundTransport: inboundTransport,
      outboundTransport: outboundTransport,
      eventStore: store,
      protocolStore: protocolStore,
      fetchPreKeys: preKeyClient.fetchPreKeys,
      uploadPreKeys: preKeyClient.uploadPreKeys,
      config: SecureMessengerConfig(
        logConfig: SecureMessengerLogConfig(
          commPipeInbound: _componentLog('inbound', logLevel),
          commPipeOutbound: _componentLog('outbound', logLevel),
          eventStore: _componentLog('eventStore', logLevel),
          codec: _componentLog('codec', logLevel),
          encryption: _componentLog('encrypt', logLevel),
          decryption: _componentLog('decrypt', logLevel),
          keyManager: _componentLog('keyMgr', logLevel),
          keyDatabase: _componentLog('keyDb', logLevel),
          registration: _componentLog('reg', logLevel),
          preKeys: _componentLog('preKeys', logLevel),
          session: _componentLog('session', logLevel),
          fileCrypto: _componentLog('fileCrypto', logLevel),
          messenger: _componentLog('messenger', logLevel),
        ),
      ),
    );

    // 7. Registration
    _log('generating registration fields...');
    final Map<String, dynamic> cryptoFields = await messenger.generateRegistrationFields();

    _log('registering with server...');
    final RegistrationResult regResult = await registrationClient.register(
      publicAddress: wallet.publicAddress,
      installationToken: cp.newInstallationToken(),
      signChallenge: (Map<String, dynamic> challenge, Map<String, dynamic> body) => cp.signRestoreChallengeForBody(
        privateKeyHex: wallet.privateKey,
        publicAddress: wallet.publicAddress,
        challengeData: challenge,
        restoreBody: body,
      ),
      cryptoFields: cryptoFields,
      firebaseToken: config.firebaseToken,
    );

    auth.accessToken = regResult.accessToken;
    _log('registered: username=${regResult.username}');

    await messenger.onRegistrationConfirmed(wallet.publicAddress);

    return SecSendSession(
      messenger: messenger,
      preKeyClient: preKeyClient,
      registrationClient: registrationClient,
      keyDatabase: keyDb,
      publicAddress: wallet.publicAddress,
      username: regResult.username,
      accessToken: regResult.accessToken,
      onDispose: () async {
        preKeyClient.dispose();
        registrationClient.dispose();
        await inboundTransport.dispose();
        await keyDb.close();
      },
    );
  }
}
