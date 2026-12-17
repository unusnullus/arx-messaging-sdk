/// Match the host's device-address convention for both realtime and fetch
/// ingress. A legacy frame without a device token keeps its base sender.
String resolveToolSenderAddress(String baseSender, Map<String, dynamic> frame) {
  final Object? token = frame['installation_token'];
  return token is String && token.isNotEmpty && baseSender.isNotEmpty ? '$baseSender::$token' : baseSender;
}
