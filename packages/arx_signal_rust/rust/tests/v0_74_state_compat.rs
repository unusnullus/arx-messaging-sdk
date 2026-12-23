//! State written by libsignal v0.74.1 through this bridge
//! (../../test/fixtures/rust_v0_74_1_state.json) on the current libsignal: what
//! an installed app holds when it updates. The fixture is frozen; the engine
//! that wrote it is gone from this crate.
//!
//! Gate for every libsignal bump: keep green in CI.

use std::collections::BTreeMap;

use arx_signal_rust::api::protocol::*;
use arx_signal_rust::api::signing::identity_verify;
use arx_signal_rust::api::types::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use futures::executor::block_on;
use libsignal_protocol::{
    group_decrypt, DeviceId, InMemSenderKeyStore, ProtocolAddress, SenderKeyRecord, SenderKeyStore,
};
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../test/fixtures/rust_v0_74_1_state.json")).unwrap()
}

fn b64(v: &Value) -> Vec<u8> {
    STANDARD.decode(v.as_str().unwrap()).unwrap()
}

fn addr(name: &str) -> SignalAddress {
    SignalAddress {
        name: name.to_owned(),
        device_id: 1,
    }
}

fn rows<'a>(device: &'a Value, key: &str) -> &'a [Value] {
    device[key].as_array().unwrap()
}

/// One device's CypherKey rows.
struct Dev {
    name: String,
    identity_key_pair: Vec<u8>,
    registration_id: u32,
    sessions: BTreeMap<String, Vec<u8>>,
    identities: BTreeMap<String, Vec<u8>>,
    pre_keys: BTreeMap<u32, Vec<u8>>,
    signed_pre_keys: BTreeMap<u32, Vec<u8>>,
    kyber_pre_keys: BTreeMap<u32, Vec<u8>>,
    last_resort_kyber_id: u32,
}

impl Dev {
    fn load(fx: &Value, name: &str) -> Self {
        let d = &fx["devices"][name];
        let addressed = |key: &str| {
            rows(d, key)
                .iter()
                .map(|r| (r["name"].as_str().unwrap().to_owned(), b64(&r["record"])))
                .collect()
        };
        let by_id = |key: &str| {
            rows(d, key)
                .iter()
                .map(|r| (r["id"].as_u64().unwrap() as u32, b64(&r["record"])))
                .collect()
        };
        Dev {
            name: name.to_owned(),
            identity_key_pair: b64(&d["identity_key_pair"]),
            registration_id: d["registration_id"].as_u64().unwrap() as u32,
            sessions: addressed("sessions"),
            identities: addressed("identities"),
            pre_keys: by_id("pre_keys"),
            signed_pre_keys: by_id("signed_pre_keys"),
            kyber_pre_keys: by_id("kyber_pre_keys"),
            last_resort_kyber_id: d["kyber_last_resort_id"].as_u64().unwrap() as u32,
        }
    }

    fn snapshot(&self) -> StoreSnapshot {
        let addressed = |m: &BTreeMap<String, Vec<u8>>| {
            m.iter()
                .map(|(n, r)| AddressedRecord {
                    address: addr(n),
                    record: r.clone(),
                })
                .collect()
        };
        let by_id = |m: &BTreeMap<u32, Vec<u8>>| {
            m.iter()
                .map(|(id, r)| IdRecord {
                    id: *id,
                    record: r.clone(),
                })
                .collect()
        };
        StoreSnapshot {
            identity_key_pair: self.identity_key_pair.clone(),
            registration_id: self.registration_id,
            sessions: addressed(&self.sessions),
            identities: addressed(&self.identities),
            pre_keys: by_id(&self.pre_keys),
            signed_pre_keys: by_id(&self.signed_pre_keys),
            kyber_pre_keys: by_id(&self.kyber_pre_keys),
        }
    }

    fn commit(&mut self, c: StoreChanges) {
        assert!(c.replaced_identities.is_empty());
        for r in c.sessions {
            self.sessions.insert(r.address.name, r.record);
        }
        for r in c.identities {
            self.identities.insert(r.address.name, r.record);
        }
        for id in c.removed_pre_key_ids {
            self.pre_keys.remove(&id);
        }
        for id in c.used_kyber_pre_key_ids {
            if id != self.last_resort_kyber_id {
                self.kyber_pre_keys.remove(&id);
            }
        }
    }

    fn try_send(&mut self, to: &str, text: &str) -> Result<EncryptOutput, SignalBridgeError> {
        let out = encrypt(self.snapshot(), addr(to), text.as_bytes().to_vec())?;
        self.commit(out.changes.clone());
        Ok(out)
    }

    fn receive(&mut self, from: &str, kind: SignalMessageKind, ciphertext: Vec<u8>) -> Vec<u8> {
        let out = decrypt(self.snapshot(), addr(from), kind, ciphertext).unwrap();
        self.commit(out.changes);
        out.plaintext
    }

    fn deliver(&mut self, fx: &Value, label: &str) {
        let m = rows(fx, "in_flight")
            .iter()
            .find(|m| m["label"] == label)
            .unwrap();
        let kind = match m["kind"].as_str().unwrap() {
            "prekey" => SignalMessageKind::PreKey,
            _ => SignalMessageKind::Whisper,
        };
        let plain = self.receive(m["from"].as_str().unwrap(), kind, b64(&m["ciphertext"]));
        assert_eq!(
            plain,
            m["plaintext"].as_str().unwrap().as_bytes(),
            "{label}"
        );
    }

    fn session(&self, peer: &str) -> SessionInfo {
        session_info(self.sessions[peer].clone()).unwrap()
    }
}

/// Alternating messages, `a` first.
fn converse(a: &mut Dev, b: &mut Dev, turns: usize) {
    for i in 0..turns {
        let (from, to) = if i % 2 == 0 {
            (&mut *a, &mut *b)
        } else {
            (&mut *b, &mut *a)
        };
        let text = format!("turn {i}");
        let out = from.try_send(&to.name, &text).unwrap();
        assert_eq!(out.kind, SignalMessageKind::Whisper);
        assert_eq!(
            to.receive(&from.name, out.kind, out.ciphertext),
            text.as_bytes()
        );
    }
}

#[test]
fn every_record_loads_with_its_contents() {
    let fx = fixture();
    for (name, d) in fx["devices"].as_object().unwrap() {
        let public = identity_public_key(b64(&d["identity_key_pair"])).unwrap();
        assert_eq!(public, b64(&d["public_key"]), "{name}");
        for r in rows(d, "sessions") {
            session_info(b64(&r["record"])).unwrap();
        }
        for r in rows(d, "pre_keys") {
            let info = pre_key_record_info(b64(&r["record"])).unwrap();
            assert_eq!(u64::from(info.id), r["id"].as_u64().unwrap());
        }
        for (key, read) in [
            ("signed_pre_keys", signed_pre_key_record_info as fn(_) -> _),
            ("kyber_pre_keys", kyber_pre_key_record_info),
        ] {
            for r in rows(d, key) {
                let info: KeyRecordInfo = read(b64(&r["record"])).unwrap();
                assert_eq!(u64::from(info.id), r["id"].as_u64().unwrap());
                assert!(
                    identity_verify(public.clone(), info.public_key.clone(), info.signature)
                        .unwrap(),
                    "{name} {key} {}",
                    info.id
                );
                if key == "kyber_pre_keys" {
                    assert_eq!(info.public_key[0], 0x08, "Kyber1024");
                }
            }
        }
    }
}

#[test]
fn pq_sessions_continue() {
    let fx = fixture();
    let mut alice = Dev::load(&fx, "alice");
    let mut bob = Dev::load(&fx, "bob");
    for label in ["alice_to_bob_second", "alice_to_bob_first"] {
        bob.deliver(&fx, label);
    }
    alice.deliver(&fx, "bob_to_alice");
    converse(&mut alice, &mut bob, 10);
    converse(&mut bob, &mut alice, 10);
    for info in [alice.session("bob"), bob.session("alice")] {
        assert_eq!(info.session_version, 4);
        assert!(info.has_pq_ratchet_state);
        assert!(info.can_encrypt);
    }
}

#[test]
fn unread_first_messages_decrypt_with_stored_kyber_keys() {
    let fx = fixture();
    let mut bob = Dev::load(&fx, "bob");
    for label in [
        "carol_to_bob_pqxdh_one_time",
        "erin_to_bob_pqxdh_last_resort",
    ] {
        bob.deliver(&fx, label);
    }
    for name in ["carol", "erin"] {
        assert_eq!(bob.session(name).session_version, 4);
        assert!(bob.session(name).has_pq_ratchet_state);
    }
    assert!(bob.kyber_pre_keys.contains_key(&bob.last_resort_kyber_id));
}

/// An X3DH session (the peer's bundle had no Kyber key) is not upgraded, but
/// carries messages both ways as before.
#[test]
fn classical_sessions_continue() {
    let fx = fixture();
    let mut alice = Dev::load(&fx, "alice");
    let mut dave = Dev::load(&fx, "dave");
    alice.deliver(&fx, "dave_to_alice_classical");
    converse(&mut alice, &mut dave, 10);
    converse(&mut dave, &mut alice, 10);
    for info in [alice.session("dave"), dave.session("alice")] {
        assert_eq!(info.session_version, 3);
        assert!(info.can_encrypt);
    }
}

/// The fixture is older than the 30 days libsignal gives a session whose first
/// message was never answered. v0.74.1 refused these too.
#[test]
fn old_unanswered_sessions_cannot_encrypt() {
    let fx = fixture();
    for name in ["carol", "erin"] {
        let mut dev = Dev::load(&fx, name);
        assert!(!dev.session("bob").can_encrypt, "{name}");
        let err = dev.try_send("bob", "again").unwrap_err();
        assert_eq!(err.kind, SignalErrorKind::NoSession);
    }
}

#[test]
fn stored_sender_keys_decrypt() {
    let fx = fixture();
    let sender = ProtocolAddress::new("alice".into(), DeviceId::new(1).unwrap());
    let row = &fx["devices"]["bob"]["sender_keys"][0];
    let record = SenderKeyRecord::deserialize(&b64(&row["record"])).unwrap();
    let distribution = uuid::Uuid::from_slice(&b64(&row["distribution_id"])).unwrap();
    let mut store = InMemSenderKeyStore::new();
    block_on(store.store_sender_key(&sender, distribution, &record)).unwrap();
    for g in rows(&fx, "group_in_flight") {
        let plain = block_on(group_decrypt(&b64(&g["ciphertext"]), &mut store, &sender)).unwrap();
        assert_eq!(plain, g["plaintext"].as_str().unwrap().as_bytes());
    }
}
