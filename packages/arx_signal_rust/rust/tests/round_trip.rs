//! AM-1809 Phase 0 spike 1: 1:1 round trips through the snapshot → changes
//! API, with a tiny "database" standing in for signal_keys.db.

use std::collections::BTreeMap;

use arx_signal_rust::api::protocol::*;
use arx_signal_rust::api::types::*;
use libsignal_protocol::SessionRecord;

/// Stand-in for the Dart CypherKey table: applies StoreChanges, builds
/// StoreSnapshots.
struct Device {
    address: SignalAddress,
    identity: GeneratedIdentity,
    registration_id: u32,
    sessions: BTreeMap<(String, u32), Vec<u8>>,
    identities: BTreeMap<(String, u32), Vec<u8>>,
    pre_keys: BTreeMap<u32, Vec<u8>>,
    signed_pre_keys: BTreeMap<u32, Vec<u8>>,
    kyber_pre_keys: BTreeMap<u32, Vec<u8>>,
    last_resort_kyber_id: Option<u32>,
    // public halves, as uploaded to the backend
    published_pre_key: Option<GeneratedKey>,
    published_signed: GeneratedKey,
    published_kyber: Option<GeneratedKey>,
}

impl Device {
    fn new(name: &str, with_kyber: bool) -> Self {
        let identity = generate_identity_key_pair();
        let pre = generate_pre_keys(1, 100).unwrap();
        let signed = generate_signed_pre_key(identity.key_pair.clone(), 1).unwrap();
        let mut d = Device {
            address: SignalAddress {
                name: name.to_owned(),
                device_id: 1,
            },
            registration_id: generate_registration_id(),
            sessions: BTreeMap::new(),
            identities: BTreeMap::new(),
            pre_keys: pre.iter().map(|k| (k.id, k.record.clone())).collect(),
            signed_pre_keys: [(signed.id, signed.record.clone())].into(),
            kyber_pre_keys: BTreeMap::new(),
            last_resort_kyber_id: None,
            published_pre_key: Some(pre[0].clone()),
            published_signed: signed,
            published_kyber: None,
            identity,
        };
        if with_kyber {
            let one_time = generate_kyber_pre_keys(d.identity.key_pair.clone(), 1, 10).unwrap();
            let last_resort =
                generate_kyber_pre_keys(d.identity.key_pair.clone(), 0xFF_FFFF, 1).unwrap();
            for k in one_time.iter().chain(&last_resort) {
                d.kyber_pre_keys.insert(k.id, k.record.clone());
            }
            d.last_resort_kyber_id = Some(last_resort[0].id);
            d.published_kyber = Some(one_time[0].clone());
        }
        d
    }

    fn bundle(&self) -> PreKeyBundleInput {
        PreKeyBundleInput {
            registration_id: self.registration_id,
            device_id: self.address.device_id,
            pre_key_id: self.published_pre_key.as_ref().map(|k| k.id),
            pre_key_public: self
                .published_pre_key
                .as_ref()
                .map(|k| k.public_key.clone()),
            signed_pre_key_id: self.published_signed.id,
            signed_pre_key_public: self.published_signed.public_key.clone(),
            signed_pre_key_signature: self.published_signed.signature.clone(),
            identity_key: self.identity.public_key.clone(),
            kyber_pre_key_id: self.published_kyber.as_ref().map(|k| k.id),
            kyber_pre_key_public: self.published_kyber.as_ref().map(|k| k.public_key.clone()),
            kyber_pre_key_signature: self.published_kyber.as_ref().map(|k| k.signature.clone()),
        }
    }

    fn snapshot(&self) -> StoreSnapshot {
        let addressed = |m: &BTreeMap<(String, u32), Vec<u8>>| {
            m.iter()
                .map(|((name, device_id), record)| AddressedRecord {
                    address: SignalAddress {
                        name: name.clone(),
                        device_id: *device_id,
                    },
                    record: record.clone(),
                })
                .collect()
        };
        let by_id = |m: &BTreeMap<u32, Vec<u8>>| {
            m.iter()
                .map(|(id, record)| IdRecord {
                    id: *id,
                    record: record.clone(),
                })
                .collect()
        };
        StoreSnapshot {
            identity_key_pair: self.identity.key_pair.clone(),
            registration_id: self.registration_id,
            sessions: addressed(&self.sessions),
            identities: addressed(&self.identities),
            pre_keys: by_id(&self.pre_keys),
            signed_pre_keys: by_id(&self.signed_pre_keys),
            kyber_pre_keys: by_id(&self.kyber_pre_keys),
        }
    }

    fn commit(&mut self, c: StoreChanges) {
        for r in c.sessions {
            self.sessions
                .insert((r.address.name, r.address.device_id), r.record);
        }
        for r in c.identities {
            self.identities
                .insert((r.address.name, r.address.device_id), r.record);
        }
        for id in c.removed_pre_key_ids {
            self.pre_keys.remove(&id);
        }
        for id in c.used_kyber_pre_key_ids {
            if Some(id) != self.last_resort_kyber_id {
                self.kyber_pre_keys.remove(&id);
            }
        }
    }

    fn start_session_with(&mut self, peer: &Device) {
        let changes =
            process_pre_key_bundle(self.snapshot(), peer.address.clone(), peer.bundle()).unwrap();
        self.commit(changes);
    }

    fn send(&mut self, to: &Device, text: &str) -> EncryptOutput {
        let out = encrypt(
            self.snapshot(),
            to.address.clone(),
            text.as_bytes().to_vec(),
        )
        .unwrap();
        self.commit(out.changes.clone());
        out
    }

    fn receive(&mut self, from: &Device, msg: &EncryptOutput) -> String {
        let out = decrypt(
            self.snapshot(),
            from.address.clone(),
            msg.kind,
            msg.ciphertext.clone(),
        )
        .unwrap();
        self.commit(out.changes);
        String::from_utf8(out.plaintext).unwrap()
    }

    fn session_with(&self, peer: &Device) -> SessionInfo {
        let key = (peer.address.name.clone(), peer.address.device_id);
        session_info(self.sessions[&key].clone()).unwrap()
    }
}

#[test]
fn rust_to_rust_uses_pqxdh_and_spqr() {
    let mut alice = Device::new("alice", true);
    let mut bob = Device::new("bob", true);

    alice.start_session_with(&bob);
    let first = alice.send(&bob, "hello bob");
    assert_eq!(first.kind, SignalMessageKind::PreKey);
    assert_eq!(first.message_version, 4, "PQXDH first message is version 4");
    assert_eq!(ciphertext_version(first.ciphertext.clone()).unwrap(), 4);

    let kyber_before = bob.kyber_pre_keys.len();
    let prekeys_before = bob.pre_keys.len();
    assert_eq!(bob.receive(&alice, &first), "hello bob");
    assert_eq!(
        bob.pre_keys.len(),
        prekeys_before - 1,
        "one-time EC prekey consumed"
    );
    assert_eq!(
        bob.kyber_pre_keys.len(),
        kyber_before - 1,
        "one-time Kyber prekey consumed"
    );

    // Several turns in both directions so SPQR advances past its first epoch.
    for i in 0..20 {
        let m = bob.send(&alice, &format!("b{i}"));
        assert_eq!(m.kind, SignalMessageKind::Whisper);
        assert_eq!(alice.receive(&bob, &m), format!("b{i}"));
        let m = alice.send(&bob, &format!("a{i}"));
        assert_eq!(bob.receive(&alice, &m), format!("a{i}"));
    }

    for info in [alice.session_with(&bob), bob.session_with(&alice)] {
        assert_eq!(info.session_version, 4);
        assert!(info.has_pq_ratchet_state);
    }
}

#[test]
fn bundle_without_kyber_is_refused() {
    // Bob stands in for a Dart 0.7.4 device: no Kyber key in his bundle.
    let alice = Device::new("alice", true);
    let bob = Device::new("bob", false);

    let err =
        process_pre_key_bundle(alice.snapshot(), bob.address.clone(), bob.bundle()).unwrap_err();
    assert_eq!(err.kind, SignalErrorKind::MissingKyberPreKey);

    // A half-filled Kyber key is a caller bug, not a peer without one.
    let mut bundle = bob.bundle();
    bundle.kyber_pre_key_id = Some(1);
    let err = process_pre_key_bundle(alice.snapshot(), bob.address.clone(), bundle).unwrap_err();
    assert_eq!(err.kind, SignalErrorKind::InvalidArgument);
}

#[test]
fn device_id_out_of_range_is_an_invalid_argument() {
    let alice = Device::new("alice", true);
    let bob = Device::new("bob", true);
    for device_id in [0, 128, 257] {
        let remote = SignalAddress {
            name: "bob".to_owned(),
            device_id,
        };
        let err =
            process_pre_key_bundle(alice.snapshot(), remote.clone(), bob.bundle()).unwrap_err();
        assert_eq!(err.kind, SignalErrorKind::InvalidArgument);
        let err = encrypt(alice.snapshot(), remote, b"x".to_vec()).unwrap_err();
        assert_eq!(err.kind, SignalErrorKind::InvalidArgument);
    }
}

#[test]
fn last_resort_kyber_key_is_reported_but_kept() {
    let mut alice = Device::new("alice", true);
    let mut bob = Device::new("bob", true);
    bob.published_kyber = Some(GeneratedKey {
        // backend served the last-resort key because one-time keys ran out
        ..generate_kyber_pre_keys(bob.identity.key_pair.clone(), 0xFF_FFFE, 1)
            .unwrap()
            .remove(0)
    });
    let last_resort = bob.published_kyber.clone().unwrap();
    bob.kyber_pre_keys
        .insert(last_resort.id, last_resort.record.clone());
    bob.last_resort_kyber_id = Some(last_resort.id);

    alice.start_session_with(&bob);
    let first = alice.send(&bob, "pq via last resort");
    let out = decrypt(
        bob.snapshot(),
        alice.address.clone(),
        first.kind,
        first.ciphertext.clone(),
    )
    .unwrap();
    assert_eq!(out.changes.used_kyber_pre_key_ids, vec![last_resort.id]);
    bob.commit(out.changes);
    assert!(bob.kyber_pre_keys.contains_key(&last_resort.id));
}

#[test]
fn errors_map_to_signal_crypto_failure_classes() {
    let mut alice = Device::new("alice", true);
    let mut bob = Device::new("bob", true);

    // No session yet.
    let err = encrypt(alice.snapshot(), bob.address.clone(), b"x".to_vec()).unwrap_err();
    assert_eq!(err.kind, SignalErrorKind::NoSession);

    alice.start_session_with(&bob);
    let first = alice.send(&bob, "once");
    bob.receive(&alice, &first);
    let second = alice.send(&bob, "twice");
    bob.receive(&alice, &second);

    // Replaying a message after its keys were used.
    let err = decrypt(
        bob.snapshot(),
        alice.address.clone(),
        second.kind,
        second.ciphertext.clone(),
    )
    .unwrap_err();
    assert_eq!(err.kind, SignalErrorKind::DuplicateMessage);

    // Garbage.
    let err = decrypt(
        bob.snapshot(),
        alice.address.clone(),
        SignalMessageKind::Whisper,
        vec![0x44, 1, 2, 3],
    )
    .unwrap_err();
    assert_eq!(err.kind, SignalErrorKind::InvalidMessage);

    // A changed identity key is untrusted until Dart saves it (TOFU retry).
    let mut impostor = Device::new("bob", true);
    impostor.address = bob.address.clone();
    let err = process_pre_key_bundle(alice.snapshot(), bob.address.clone(), impostor.bundle())
        .unwrap_err();
    assert_eq!(err.kind, SignalErrorKind::UntrustedIdentity);
}

#[test]
fn failed_operation_writes_nothing() {
    let mut alice = Device::new("alice", true);
    let mut bob = Device::new("bob", true);
    alice.start_session_with(&bob);
    let first = alice.send(&bob, "hello");
    let mut tampered = first.ciphertext.clone();
    let last = tampered.len() - 1;
    tampered[last] ^= 0xFF;
    let before = bob.snapshot();
    assert!(decrypt(before, alice.address.clone(), first.kind, tampered).is_err());
    // The real message still decrypts: nothing was consumed by the failure.
    assert_eq!(bob.receive(&alice, &first), "hello");
}

/// libsignal retires the active session when two devices keep talking past each
/// other. Such a record must read as "start a new session", not as an error.
#[test]
fn record_without_an_active_session_cannot_encrypt() {
    let mut alice = Device::new("alice", true);
    let mut bob = Device::new("bob", true);
    alice.start_session_with(&bob);
    let first = alice.send(&bob, "hello");
    bob.receive(&alice, &first);

    let key = (bob.address.name.clone(), bob.address.device_id);
    let mut record = SessionRecord::deserialize(&alice.sessions[&key]).unwrap();
    record.archive_current_state().unwrap();
    alice.sessions.insert(key, record.serialize().unwrap());

    let info = alice.session_with(&bob);
    assert_eq!(info.session_version, 0);
    assert!(!info.can_encrypt && !info.has_pq_ratchet_state);
    let err = encrypt(alice.snapshot(), bob.address.clone(), b"x".to_vec()).unwrap_err();
    assert_eq!(err.kind, SignalErrorKind::NoSession);
}
