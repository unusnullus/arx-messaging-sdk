import 'package:test/test.dart';

import '../../tools/utils/device_routing.dart';

void main() {
  test('device sender uses wire address separator for the ACK destination', () {
    expect(resolveToolSenderAddress('sender', <String, dynamic>{'installation_token': 'device'}), 'sender::device');
  });

  test('legacy and missing sender metadata remain unchanged', () {
    for (final Object? token in <Object?>[null, '', 7]) {
      expect(resolveToolSenderAddress('sender', <String, dynamic>{'installation_token': token}), 'sender');
    }
    expect(resolveToolSenderAddress('sender', <String, dynamic>{}), 'sender');
    expect(resolveToolSenderAddress('', <String, dynamic>{'installation_token': 'device'}), '');
  });
}
