import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

/// Abstract session store that wraps [SessionStore] from libsignal.
abstract class SignalSessionStore extends SessionStore {
  @override
  Future<SessionRecord> loadSession(SignalProtocolAddress address);

  @override
  Future<List<int>> getSubDeviceSessions(String name);

  @override
  Future<void> storeSession(SignalProtocolAddress address, SessionRecord record);

  @override
  Future<bool> containsSession(SignalProtocolAddress address);

  @override
  Future<void> deleteSession(SignalProtocolAddress address);

  @override
  Future<void> deleteAllSessions(String name);
}
