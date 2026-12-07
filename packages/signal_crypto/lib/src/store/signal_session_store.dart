import 'package:signal_crypto/signal_types.dart';

/// Abstract session store.
abstract class SignalSessionStore {
  Future<SessionRecord> loadSession(SignalProtocolAddress address);

  Future<List<int>> getSubDeviceSessions(String name);

  Future<void> storeSession(SignalProtocolAddress address, SessionRecord record);

  Future<bool> containsSession(SignalProtocolAddress address);

  Future<void> deleteSession(SignalProtocolAddress address);

  Future<void> deleteAllSessions(String name);
}
