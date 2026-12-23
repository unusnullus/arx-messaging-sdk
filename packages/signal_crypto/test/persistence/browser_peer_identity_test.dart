import 'dart:typed_data';

import 'package:signal_crypto/signal_crypto.dart' show CypherKeyType;
import 'package:signal_crypto/signal_crypto_messaging.dart';
import 'package:signal_crypto/testing.dart';
import 'package:sqlite3/common.dart';
import 'package:sqlite3/sqlite3.dart';
import 'package:test/test.dart';

import '../support/fake_identity_verifier.dart';

const SignalProtocolAddress _bob = SignalProtocolAddress('123::installation-a', 1);

/// A browser-style store: identity and session live in the CypherKey rows the
/// decision store edits, with no protocol transaction.
class _BrowserStore extends InMemoryProtocolStore {
  _BrowserStore(this.db, IdentityKeyPair local) : super(identityKeyPair: local, localAddressId: 7);

  final CommonDatabase db;

  Uint8List? _read(String type) {
    final ResultSet rows = db.select('SELECT key FROM CypherKey WHERE id = ? AND type = ?', <Object?>[_bob.getName(), type]);
    return rows.isEmpty ? null : rows.single['key'] as Uint8List;
  }

  void _write(String id, String type, Uint8List bytes) =>
      db.execute('INSERT OR REPLACE INTO CypherKey VALUES (?, ?, ?)', <Object?>[id, type, bytes]);

  @override
  Future<IdentityKey?> getIdentity(SignalProtocolAddress address) async {
    final Uint8List? bytes = _read('IDENTITY');
    return bytes == null ? null : IdentityKey.fromBytes(bytes, 0);
  }

  @override
  Future<bool> saveIdentity(SignalProtocolAddress address, IdentityKey? identityKey) async {
    _write(address.getName(), 'IDENTITY', identityKey!.serialize());
    return true;
  }

  @override
  Future<bool> isTrustedIdentity(SignalProtocolAddress address, IdentityKey? identityKey, Direction direction) async {
    final IdentityKey? pinned = await getIdentity(address);
    return pinned == null || pinned == identityKey;
  }

  @override
  Future<Uint8List?> loadSessionBytes(SignalProtocolAddress address) async => _read('SESSION');

  @override
  Future<void> storeSessionBytes(SignalProtocolAddress address, Uint8List record) async => _write(address.getName(), 'SESSION', record);

  @override
  Future<bool> containsSession(SignalProtocolAddress address) async => _read('SESSION') != null;
}

void main() {
  setUpAll(ensureSignalRustLoaded);

  for (final PeerIdentityDecision decision in PeerIdentityDecision.values) {
    test('browser store: a changed key answered ${decision.name}', () async {
      final Database db = sqlite3.openInMemory();
      addTearDown(db.dispose);
      db.execute('CREATE TABLE CypherKey (id TEXT, type TEXT, key BLOB NOT NULL, PRIMARY KEY (id, type))');
      final IdentityKeyPair local = generateIdentityKeyPair();
      final IdentityKey pinned = generateIdentityKeyPair().getPublicKey();
      final _BrowserStore store = _BrowserStore(db, local);
      store._write('__local__', CypherKeyType.identity.value, local.serialize());
      store._write(_bob.getName(), CypherKeyType.identity.value, pinned.serialize());
      store._write(_bob.getName(), CypherKeyType.session.value, Uint8List.fromList(<int>[1, 2, 3]));
      int flushes = 0;

      final IdentityKeyPair bob = generateIdentityKeyPair();
      final ECKeyPair signed = Curve.generateKeyPair();
      final Uint8List signature = Curve.calculateSignature(bob.getPrivateKey(), signed.publicKey.serialize());
      final PreKeyBundle bundle = withKyberPreKey(
        PreKeyBundle(9, 1, null, null, 22, signed.publicKey, signature, bob.getPublicKey()),
        generateKyberPreKey(bob, 1).public,
      );
      final FakeIdentityVerifier verifier = FakeIdentityVerifier(decision);
      final Future<void> build = SignalSessionService(
        protocolStore: store,
        identityVerifier: verifier,
        identityChanges: CommonSqliteIdentityChangeStore(db, afterWrite: () async => flushes++),
      ).buildSession(_bob, bundle);

      switch (decision) {
        case PeerIdentityDecision.accept || PeerIdentityDecision.acceptUnverified:
          await build;
          expect(await store.getIdentity(_bob), bob.getPublicKey());
          expect(await store.loadSessionBytes(_bob), isNot(<int>[1, 2, 3]));
          expect(flushes, greaterThan(0));
          expect(verifier.replacements, hasLength(1));
        case PeerIdentityDecision.refuse || PeerIdentityDecision.defer:
          await expectLater(build, throwsA(isA<PeerIdentityException>()));
          expect(await store.getIdentity(_bob), pinned);
          expect(await store.loadSessionBytes(_bob), <int>[1, 2, 3]);
          expect(flushes, 0);
      }
    });
  }
}
