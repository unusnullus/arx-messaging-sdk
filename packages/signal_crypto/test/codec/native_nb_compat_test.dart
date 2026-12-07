import 'dart:convert';

import 'package:signal_crypto/signal_crypto.dart';
import 'package:test/test.dart';

import 'helpers/codec_test_env.dart';
import 'package:signal_crypto/testing.dart' show ensureSignalRustLoaded;

void main() {
  setUpAll(ensureSignalRustLoaded);
  test('unchanged Native decoder opens SDK NB carrier from initial bot endpoint PreKey without fetching sender keys', () async {
    final CodecTestEnv env = CodecTestEnv();
    await env.setUp(bobPreKeyProviderOverride: FailingPreKeyProvider());
    addTearDown(env.tearDown);
    // Establish sender->recipient only. The recipient has never seen botc_.
    await env.aliceCodec.encode(<String, dynamic>{'unused': true}, recipientId: kBobPeerId, eventTypeWireValue: kEncryptedWireValue);
    final String ciphertext = base64Encode(
      await SignalEncryptionService(protocolStore: env.aliceStore).encryptBytes(
        base64Decode(
          'H4sIBAAAAAAC/yUATkIhAAEAAQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eH1WOUQ6CMBBEr2L2GxJQVOwhvIAxzVK20qS0pC0qIdxdChjjz2QzM2+yI7TkPT6IqxoY5PtDcTydyzQeaRGljPL1L1gJSAD70FjHhTUBRVhR+zLkfpm2AjUPqiVgeZZlCYgGt2pHS3Mxtg0P7DbC31DvyRmMPFS9V2b+k6/ZdE8g0DvEsquVQTfsrhjUk3aOOj3MsPJcOttyK6WeUWAStafpAwVXIVzvAAAA',
        ),
        SignalAddressParser().parse(kBobPeerId),
      ),
    );
    final Map<String, dynamic> result = await env.bobCodec.decode(
      ciphertext,
      senderId: 'owner::botc_endpoint',
      eventTypeWireValue: kEncryptedWireValue,
    );
    expect(result['text'], 'ordinary Native reply');
    expect(result['author_contact_id'], 'owner');
    expect(result.containsKey('business_connection_id'), isFalse);
    expect(env.bobProvider.fetchCount, 0);
  });
}
