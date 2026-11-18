import 'package:dart_pusher_channels/dart_pusher_channels.dart';

/// Browser arm. The library's connection; Windows is the only target with
/// its own socket.
PusherChannelsConnection openPusherConnection(Uri uri) {
  return PusherChannelsWebSocketConnection(uri: uri);
}
