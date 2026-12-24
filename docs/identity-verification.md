# Peer identity verification

The SDK does not trust a new or changed peer identity key without asking the host.
The host implements `PeerIdentityVerifier` and passes it as `identityVerifier` to
`SecureMessengerFactory.create`, `SecureMessengerDI.register`, `SignalCryptoDI.register`,
or directly to `SignalSessionService` and `SignalDecryptionService`.

```dart
abstract interface class PeerIdentityVerifier {
  Future<PeerIdentityDecision> judge(PeerIdentityRequest request);
  void identityReplaced(PeerIdentityReplacement replacement);
}
```

The SDK does not check wallet signatures. That is the verifier's work.

## When it is asked

| Operation | Asked | `binding` |
| --- | --- | --- |
| Building a session from a prekey bundle | every build, first contact included | the bundle's, if any |
| Processing an inbound PreKey message | every PreKey message, until the peer switches to ordinary messages | none |
| Ordinary (whisper) messages, existing sessions | never | |
| Heal (`rebuildPeerSession`) | only if the key is not a change; a changed key is refused unasked | the bundle's |
| Notification previews | never (no verifier); a changed key is refused | |
| `prepareReceive` | first contact and the pinned key; a changed key is refused unasked | none |

`judge` runs with no SDK lock or transaction held, so it may use the network and the
identity-change store. It must not encrypt for, decrypt from or build a session with the
peer it is judging. Bound its waiting time and answer `defer` when it runs out: an
inbound pipe decodes one event at a time and waits for the answer.

The answer is applied only while the pinned key is still the one in the request.
Otherwise the SDK asks again, and defers after three tries.

## Answers

| Answer | Effect |
| --- | --- |
| `accept` | The session is established. A changed key replaces the pin and the old session, and `identityReplaced` is called with `verified: true`. |
| `acceptUnverified` | The same, with `verified: false`. |
| `refuse` | `PeerIdentityRefusedException`. No pin or session changes and no prekey is consumed. |
| `defer` | `PeerIdentityDeferredException`. The same, and the caller retries. |

A peer without a Kyber prekey is refused before the verifier is asked, with
`MissingKyberPreKeyException`: no session could be started with its key anyway.

A verifier that throws counts as `defer`. Without a verifier a first contact is pinned and
a changed key is refused.

Both exceptions are `UntrustedIdentityException`s. `SignalCodec` does not wrap them in
`SessionNotEstablished` or `DecryptionFailure`.

## Accepting a change

With `identityChanges` set (`SqliteIdentityChangeStore` or
`CommonSqliteIdentityChangeStore`), an accepted change goes through that store, which
replaces the pin and drops the session in one transaction. A change the user rejected
there stays refused. `SecureMessengerDI.register` with `protocolStoreDbPath` sets it up
itself. Without it, the replacement and the new session are written in one protocol
transaction where the protocol store has transactions.

`identityReplaced` is called after the commit, with no lock held. A process that dies in
between loses that call, so clear a stored "verified" state before answering `accept` to a
request with `replacesPinnedKey`, and use the callback for the notice.

## Retrying

Nothing is consumed by a refusal or a deferral, so the same call, with the same
ciphertext, succeeds once the verifier accepts. A new session with a refused device is not
tried again for ten minutes, because every key fetch spends one of its one-time prekeys. A
host whose `PreKeyProvider` remembers refusals itself sets
`SecureMessengerConfig.rememberRefusedIdentities` to false and decides when to ask again.

In an inbound pipe, a deferred event stays pending and is retried with backoff (at most
five minutes apart) without using up the retry limit; after seven days it is quarantined.
A refused event is quarantined at once, like any other untrusted identity. Outbound sends
fail with the exception and follow the outbound pipe's own retry policy.
