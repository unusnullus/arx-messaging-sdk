import 'package:dart_pusher_channels/dart_pusher_channels.dart';

/// Browser arm. The library's connection.
PusherChannelsConnection openPusherConnection(Uri uri) {
  return PusherChannelsWebSocketConnection(uri: uri);
}
