// AM-1809 Phase 0 spike 3 — writes test/fixtures/dart_0_7_4_state.json: the
// signal_keys.db records a Dart 0.7.4 device holds mid-conversation, plus
// messages still in flight when the app updates to the Rust engine.
//
// Each record is the exact blob the CypherKey.key column stores
// (docs/cypher-key-table.md §11): IdentityKeyPair / IdentityKey /
// SessionRecord / PreKeyRecord / SignedPreKeyRecord / SenderKeyRecord
// .serialize(). Rust must load them as they are (in-place migration) and
// decrypt what is in flight.
//
// The fixture is committed: regenerate only on purpose, never in CI.
//
//   dart run tool/generate_state_fixtures.dart

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:libsignal_protocol_dart/libsignal_protocol_dart.dart';

const _group = 'arx-group-0001';

Uint8List _utf8(String s) => Uint8List.fromList(utf8.encode(s));
String _b64(List<int> b) => base64.encode(b);

class Device {
  Device(this.name)
    : address = SignalProtocolAddress(name, 1),
      identity = generateIdentityKeyPair(),
      registrationId = generateRegistrationId(false) {
    store = InMemorySignalProtocolStore(identity, registrationId);
  }

  final String name;
  final SignalProtocolAddress address;
  final IdentityKeyPair identity;
  final int registrationId;
  late final InMemorySignalProtocolStore store;
  final senderKeys = InMemorySenderKeyStore();
  final preKeyIds = <int>[];
  final peers = <SignalProtocolAddress>[];
  final senderKeyNames = <SenderKeyName>[];

  /// Uploads [count] one-time prekeys starting at [start] and signed prekey 1,
  /// like registration does today.
  Future<void> register({int start = 1, int count = 3}) async {
    for (final pk in generatePreKeys(start, count)) {
      await store.storePreKey(pk.id, pk);
      preKeyIds.add(pk.id);
    }
    final signed = generateSignedPreKey(identity, 1);
    await store.storeSignedPreKey(signed.id, signed);
  }

  Future<PreKeyBundle> bundle(int preKeyId) async {
    final pk = await store.loadPreKey(preKeyId);
    final signed = await store.loadSignedPreKey(1);
    return PreKeyBundle(
      registrationId,
      address.getDeviceId(),
      pk.id,
      pk.getKeyPair().publicKey,
      signed.id,
      signed.getKeyPair().publicKey,
      signed.signature,
      identity.getPublicKey(),
    );
  }

  Future<void> startSession(Device peer, int preKeyId) async {
    await SessionBuilder.fromSignalStore(store, peer.address).processPreKeyBundle(await peer.bundle(preKeyId));
    peers.add(peer.address);
  }

  SessionCipher cipher(Device peer) => SessionCipher.fromStore(store, peer.address);

  Future<Map<String, Object>> send(Device to, String text) async {
    final m = await cipher(to).encrypt(_utf8(text));
    return {
      'from': name,
      'to': to.name,
      'kind': m.getType() == CiphertextMessage.prekeyType ? 'prekey' : 'whisper',
      'ciphertext': _b64(m.serialize()),
      'plaintext': text,
    };
  }

  Future<String> receive(Map<String, Object> msg, Device from) async {
    final bytes = base64.decode(msg['ciphertext']! as String);
    final c = cipher(from);
    final Uint8List plain;
    if (msg['kind'] == 'prekey') {
      plain = await c.decrypt(PreKeySignalMessage(bytes));
      if (!peers.contains(from.address)) peers.add(from.address);
    } else {
      plain = await c.decryptFromSignal(SignalMessage.fromSerialized(bytes));
    }
    return utf8.decode(plain);
  }

  /// Every CypherKey row this device holds.
  Future<Map<String, Object>> snapshot() async {
    final sessions = <Map<String, Object>>[];
    final identities = <Map<String, Object>>[];
    for (final p in peers) {
      sessions.add({'name': p.getName(), 'device_id': p.getDeviceId(), 'record': _b64((await store.loadSession(p)).serialize())});
      final id = await store.getIdentity(p);
      if (id != null) {
        identities.add({'name': p.getName(), 'device_id': p.getDeviceId(), 'record': _b64(id.serialize())});
      }
    }
    final preKeys = <Map<String, Object>>[];
    for (final id in preKeyIds) {
      if (await store.containsPreKey(id)) {
        preKeys.add({'id': id, 'record': _b64((await store.loadPreKey(id)).serialize())});
      }
    }
    final senderKeyRows = <Map<String, Object>>[];
    for (final n in senderKeyNames) {
      senderKeyRows.add({
        'group_id': n.groupId,
        'name': n.sender.getName(),
        'device_id': n.sender.getDeviceId(),
        'record': _b64((await senderKeys.loadSenderKey(n)).serialize()),
      });
    }
    return {
      'registration_id': registrationId,
      'identity_key_pair': _b64(identity.serialize()),
      'public_key': _b64(identity.getPublicKey().serialize()),
      'sessions': sessions,
      'identities': identities,
      'pre_keys': preKeys,
      'signed_pre_keys': [
        {'id': 1, 'record': _b64((await store.loadSignedPreKey(1)).serialize())},
      ],
      'sender_keys': senderKeyRows,
    };
  }
}

Future<void> main() async {
  final alice = Device('alice');
  final bob = Device('bob');
  final carol = Device('carol');
  await alice.register(start: 1);
  await bob.register(start: 101);
  await carol.register(start: 201);

  // 1:1 history: X3DH, then several turns so both chains have ratcheted.
  await alice.startSession(bob, 101);
  var turn = 0;
  Future<void> exchange(Device a, Device b) async {
    final m = await a.send(b, 'history ${turn++}');
    await b.receive(m, a);
  }

  for (var i = 0; i < 3; i++) {
    await exchange(alice, bob);
    await exchange(bob, alice);
  }
  await exchange(alice, bob);
  await exchange(alice, bob);

  // Sender Keys: Alice's chain, distributed to Bob (pairwise SKDM in the app).
  final aliceGroupName = SenderKeyName(_group, alice.address);
  final skdm = await GroupSessionBuilder(alice.senderKeys).create(aliceGroupName);
  alice.senderKeyNames.add(aliceGroupName);
  final bobGroupName = SenderKeyName(_group, alice.address);
  await GroupSessionBuilder(bob.senderKeys).process(bobGroupName, SenderKeyDistributionMessageWrapper.fromSerialized(skdm.serialize()));
  bob.senderKeyNames.add(bobGroupName);
  final aliceGroup = GroupCipher(alice.senderKeys, aliceGroupName);
  final bobGroup = GroupCipher(bob.senderKeys, bobGroupName);
  for (var i = 0; i < 3; i++) {
    final g = await aliceGroup.encrypt(_utf8('group history $i'));
    await bobGroup.decrypt(g);
  }

  // In flight at update time. Bob sends first (concurrent with Alice).
  final inFlight = <Map<String, Object>>[];
  inFlight.add({...await bob.send(alice, 'bob pending 1'), 'label': 'bob_to_alice'});
  final p1 = await alice.send(bob, 'alice pending 1');
  final p2 = await alice.send(bob, 'alice pending 2');
  // Delivered out of order: exercises skipped message keys from a Dart chain.
  inFlight.add({...p2, 'label': 'alice_to_bob_second'});
  inFlight.add({...p1, 'label': 'alice_to_bob_first'});
  // A Dart device that has never talked to Bob: X3DH PreKey message against
  // Bob's Dart-written prekey 102 and signed prekey 1.
  await carol.startSession(bob, 102);
  inFlight.add({...await carol.send(bob, 'carol first contact'), 'label': 'carol_to_bob_prekey'});

  final groupInFlight = <Map<String, Object>>[];
  for (var i = 0; i < 2; i++) {
    groupInFlight.add({
      'from': 'alice',
      'group_id': _group,
      'ciphertext': _b64(await aliceGroup.encrypt(_utf8('group pending $i'))),
      'plaintext': 'group pending $i',
    });
  }

  final out = File('test/fixtures/dart_0_7_4_state.json');
  out.writeAsStringSync(
    '${const JsonEncoder.withIndent('  ').convert({
      'source': 'libsignal_protocol_dart 0.7.4',
      'note': 'records = CypherKey.key blobs; in_flight not yet decrypted by the recipient',
      'devices': {'alice': await alice.snapshot(), 'bob': await bob.snapshot(), 'carol': await carol.snapshot()},
      'sender_key_distribution': {'from': 'alice', 'group_id': _group, 'message': _b64(skdm.serialize())},
      'in_flight': inFlight,
      'group_in_flight': groupInFlight,
    })}\n',
  );
  stdout.writeln('wrote ${out.path}');
}
