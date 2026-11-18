//! AM-1809 Phase 0 spike 3 (fixture 3, writer side): records and in-flight
//! messages written by libsignal v0.74.1 through this bridge, saved to
//! test/fixtures/rust_v0_74_1_state.json. The checker crate in
//! compat/v0_106 (libsignal v0.106.2) must read them: that is the gate for
//! the Phase 2 bump.
//!
//! The fixture is committed. Regenerate only on purpose:
//!   cargo test --test generate_v0_74_fixture -- --ignored

use std::collections::BTreeMap;

use arx_signal_rust::api::protocol::*;
use arx_signal_rust::api::types::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use futures::executor::block_on;
use libsignal_protocol::{
    create_sender_key_distribution_message, group_encrypt, process_sender_key_distribution_message,
    DeviceId, InMemSenderKeyStore, ProtocolAddress, SenderKeyStore,
};
use serde_json::{json, Value};

const LAST_RESORT: u32 = 0xFF_FFFF;
/// UUIDv5-style fixed distribution id (the app derives it from the group id).
const DISTRIBUTION_ID: [u8; 16] = *b"arx-group-0001\0\0";

fn b64(b: &[u8]) -> String {
    STANDARD.encode(b)
}

fn addr(name: &str) -> SignalAddress {
    SignalAddress {
        name: name.to_owned(),
        device_id: 1,
    }
}

struct Dev {
    name: String,
    identity: GeneratedIdentity,
    registration_id: u32,
    sessions: BTreeMap<String, Vec<u8>>,
    identities: BTreeMap<String, Vec<u8>>,
    pre_keys: BTreeMap<u32, Vec<u8>>,
    signed: GeneratedKey,
    kyber: BTreeMap<u32, Vec<u8>>,
    pre_pub: BTreeMap<u32, GeneratedKey>,
    kyber_pub: BTreeMap<u32, GeneratedKey>,
}

impl Dev {
    fn new(name: &str, pre_start: u32) -> Self {
        let identity = generate_identity_key_pair();
        let pre = generate_pre_keys(pre_start, 5).unwrap();
        let signed = generate_signed_pre_key(identity.key_pair.clone(), 1).unwrap();
        let mut kyber_keys =
            generate_kyber_pre_keys(identity.key_pair.clone(), pre_start, 3).unwrap();
        kyber_keys
            .extend(generate_kyber_pre_keys(identity.key_pair.clone(), LAST_RESORT, 1).unwrap());
        Dev {
            name: name.to_owned(),
            registration_id: generate_registration_id(),
            sessions: BTreeMap::new(),
            identities: BTreeMap::new(),
            pre_keys: pre.iter().map(|k| (k.id, k.record.clone())).collect(),
            pre_pub: pre.into_iter().map(|k| (k.id, k)).collect(),
            kyber: kyber_keys
                .iter()
                .map(|k| (k.id, k.record.clone()))
                .collect(),
            kyber_pub: kyber_keys.into_iter().map(|k| (k.id, k)).collect(),
            signed,
            identity,
        }
    }

    fn bundle(&self, pre_key: Option<u32>, kyber: Option<u32>) -> PreKeyBundleInput {
        let p = pre_key.map(|id| &self.pre_pub[&id]);
        let k = kyber.map(|id| &self.kyber_pub[&id]);
        PreKeyBundleInput {
            registration_id: self.registration_id,
            device_id: 1,
            pre_key_id: p.map(|k| k.id),
            pre_key_public: p.map(|k| k.public_key.clone()),
            signed_pre_key_id: self.signed.id,
            signed_pre_key_public: self.signed.public_key.clone(),
            signed_pre_key_signature: self.signed.signature.clone(),
            identity_key: self.identity.public_key.clone(),
            kyber_pre_key_id: k.map(|k| k.id),
            kyber_pre_key_public: k.map(|k| k.public_key.clone()),
            kyber_pre_key_signature: k.map(|k| k.signature.clone()),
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
            identity_key_pair: self.identity.key_pair.clone(),
            registration_id: self.registration_id,
            sessions: addressed(&self.sessions),
            identities: addressed(&self.identities),
            pre_keys: by_id(&self.pre_keys),
            signed_pre_keys: vec![IdRecord {
                id: self.signed.id,
                record: self.signed.record.clone(),
            }],
            kyber_pre_keys: by_id(&self.kyber),
        }
    }

    fn commit(&mut self, c: StoreChanges) {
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
            if id != LAST_RESORT {
                self.kyber.remove(&id);
            }
        }
    }

    fn connect(&mut self, peer: &Dev, pre_key: Option<u32>, kyber: Option<u32>) {
        let c = process_pre_key_bundle(
            self.snapshot(),
            addr(&peer.name),
            peer.bundle(pre_key, kyber),
        )
        .unwrap();
        self.commit(c);
    }

    fn send(&mut self, to: &str, text: &str) -> Value {
        let out = encrypt(self.snapshot(), addr(to), text.as_bytes().to_vec()).unwrap();
        self.commit(out.changes);
        json!({
            "from": self.name, "to": to,
            "kind": if out.kind == SignalMessageKind::PreKey { "prekey" } else { "whisper" },
            "message_version": out.message_version,
            "ciphertext": b64(&out.ciphertext), "plaintext": text,
        })
    }

    fn receive(&mut self, m: &Value) {
        let kind = if m["kind"] == "prekey" {
            SignalMessageKind::PreKey
        } else {
            SignalMessageKind::Whisper
        };
        let ct = STANDARD.decode(m["ciphertext"].as_str().unwrap()).unwrap();
        let out = decrypt(self.snapshot(), addr(m["from"].as_str().unwrap()), kind, ct).unwrap();
        assert_eq!(out.plaintext, m["plaintext"].as_str().unwrap().as_bytes());
        self.commit(out.changes);
    }

    fn dump(&self, sender_keys: Vec<Value>) -> Value {
        let addressed = |m: &BTreeMap<String, Vec<u8>>| {
            m.iter()
                .map(|(n, r)| json!({"name": n, "device_id": 1, "record": b64(r)}))
                .collect::<Vec<_>>()
        };
        let by_id = |m: &BTreeMap<u32, Vec<u8>>| {
            m.iter()
                .map(|(id, r)| json!({"id": id, "record": b64(r)}))
                .collect::<Vec<_>>()
        };
        json!({
            "registration_id": self.registration_id,
            "identity_key_pair": b64(&self.identity.key_pair),
            "public_key": b64(&self.identity.public_key),
            "sessions": addressed(&self.sessions),
            "identities": addressed(&self.identities),
            "pre_keys": by_id(&self.pre_keys),
            "signed_pre_keys": [{"id": self.signed.id, "record": b64(&self.signed.record)}],
            "kyber_pre_keys": by_id(&self.kyber),
            "kyber_last_resort_id": LAST_RESORT,
            "sender_keys": sender_keys,
        })
    }
}

#[test]
#[ignore = "writes the committed fixture; run on purpose"]
fn generate() {
    let mut alice = Dev::new("alice", 1);
    let mut bob = Dev::new("bob", 101);
    let mut carol = Dev::new("carol", 201);
    let mut dave = Dev::new("dave", 301);
    let mut erin = Dev::new("erin", 401);

    // alice <-> bob: PQXDH + SPQR, several turns.
    alice.connect(&bob, Some(101), Some(101));
    for i in 0..8 {
        let (from, to) = if i % 2 == 0 {
            (&mut alice, &mut bob)
        } else {
            (&mut bob, &mut alice)
        };
        let m = from.send(&to.name.clone(), &format!("history {i}"));
        to.receive(&m);
    }
    // alice -> dave: classical session (dave's bundle has no Kyber key, as a
    // Dart device's would). Phase 2 must reset sessions like this one.
    alice.connect(&dave, Some(301), None);
    let m = alice.send("dave", "classical history");
    dave.receive(&m);
    let m = dave.send("alice", "classical reply");
    alice.receive(&m);

    let mut in_flight = vec![];
    let mut label = |mut m: Value, l: &str| {
        m["label"] = json!(l);
        in_flight.push(m);
    };
    label(bob.send("alice", "bob pending 1"), "bob_to_alice");
    let p1 = alice.send("bob", "alice pending 1");
    let p2 = alice.send("bob", "alice pending 2");
    label(p2, "alice_to_bob_second");
    label(p1, "alice_to_bob_first");
    label(
        dave.send("alice", "dave classical pending"),
        "dave_to_alice_classical",
    );
    // First contact to bob, still undelivered: one-time Kyber key, and the
    // last-resort Kyber key.
    carol.connect(&bob, Some(102), Some(102));
    label(
        carol.send("bob", "carol first contact"),
        "carol_to_bob_pqxdh_one_time",
    );
    erin.connect(&bob, Some(103), Some(LAST_RESORT));
    label(
        erin.send("bob", "erin first contact"),
        "erin_to_bob_pqxdh_last_resort",
    );

    // Native libsignal Sender Keys written by v0.74.1 (Rust-only groups).
    let alice_addr = ProtocolAddress::new("alice".into(), DeviceId::from(1u32));
    let dist = uuid_from(DISTRIBUTION_ID);
    let mut alice_sk = InMemSenderKeyStore::new();
    let mut bob_sk = InMemSenderKeyStore::new();
    let skdm = block_on(create_sender_key_distribution_message(
        &alice_addr,
        dist,
        &mut alice_sk,
        &mut rand::rng(),
    ))
    .unwrap();
    block_on(process_sender_key_distribution_message(
        &alice_addr,
        &skdm,
        &mut bob_sk,
    ))
    .unwrap();
    let mut group_in_flight = vec![];
    for i in 0..3 {
        let m = block_on(group_encrypt(
            &mut alice_sk,
            &alice_addr,
            dist,
            format!("group {i}").as_bytes(),
            &mut rand::rng(),
        ))
        .unwrap();
        group_in_flight.push(json!({"from": "alice", "plaintext": format!("group {i}"), "ciphertext": b64(m.serialized())}));
    }
    let sk_row = |store: &mut InMemSenderKeyStore| {
        let r = block_on(store.load_sender_key(&alice_addr, dist))
            .unwrap()
            .unwrap();
        vec![
            json!({"name": "alice", "device_id": 1, "distribution_id": b64(&DISTRIBUTION_ID), "record": b64(&r.serialize().unwrap())}),
        ]
    };

    let doc = json!({
        "source": "libsignal v0.74.1 via arx_signal_rust",
        "note": "records as stored in CypherKey; in_flight not yet decrypted by the recipient",
        "devices": {
            "alice": alice.dump(sk_row(&mut alice_sk)),
            "bob": bob.dump(sk_row(&mut bob_sk)),
            "carol": carol.dump(vec![]),
            "dave": dave.dump(vec![]),
            "erin": erin.dump(vec![]),
        },
        "in_flight": in_flight,
        "group_in_flight": group_in_flight,
    });
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../test/fixtures/rust_v0_74_1_state.json"
    );
    std::fs::write(path, serde_json::to_string_pretty(&doc).unwrap() + "\n").unwrap();
}

fn uuid_from(b: [u8; 16]) -> uuid::Uuid {
    uuid::Uuid::from_bytes(b)
}
