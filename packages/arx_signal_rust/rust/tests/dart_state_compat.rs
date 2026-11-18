//! AM-1809 Phase 0 spike 3 (fixture 1): records written by
//! libsignal_protocol_dart 0.7.4 (test/fixtures/dart_0_7_4_state.json, the
//! CypherKey.key blobs as stored today) load in Rust v0.74.1, which decrypts
//! the messages that were in flight when the app updated and keeps the
//! conversation going. This is the "migrate in place, no forced reset"
//! decision. Keep in CI for every libsignal bump.

use std::collections::BTreeMap;

use arx_signal_rust::api::protocol::*;
use arx_signal_rust::api::types::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use libsignal_protocol::{
    GenericSignedPreKey, IdentityKey, IdentityKeyPair, PreKeyRecord, SenderKeyRecord,
    SessionRecord, SignedPreKeyRecord,
};
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../test/fixtures/dart_0_7_4_state.json")).unwrap()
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

/// One device's CypherKey rows, loaded from the fixture.
struct Db {
    identity_key_pair: Vec<u8>,
    registration_id: u32,
    sessions: BTreeMap<(String, u32), Vec<u8>>,
    identities: BTreeMap<(String, u32), Vec<u8>>,
    pre_keys: BTreeMap<u32, Vec<u8>>,
    signed_pre_keys: BTreeMap<u32, Vec<u8>>,
}

impl Db {
    fn load(fx: &Value, name: &str) -> Self {
        let d = &fx["devices"][name];
        let addressed = |k: &str| {
            d[k].as_array()
                .unwrap()
                .iter()
                .map(|r| {
                    (
                        (
                            r["name"].as_str().unwrap().to_owned(),
                            r["device_id"].as_u64().unwrap() as u32,
                        ),
                        b64(&r["record"]),
                    )
                })
                .collect()
        };
        let by_id = |k: &str| {
            d[k].as_array()
                .unwrap()
                .iter()
                .map(|r| (r["id"].as_u64().unwrap() as u32, b64(&r["record"])))
                .collect()
        };
        Db {
            identity_key_pair: b64(&d["identity_key_pair"]),
            registration_id: d["registration_id"].as_u64().unwrap() as u32,
            sessions: addressed("sessions"),
            identities: addressed("identities"),
            pre_keys: by_id("pre_keys"),
            signed_pre_keys: by_id("signed_pre_keys"),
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
            identity_key_pair: self.identity_key_pair.clone(),
            registration_id: self.registration_id,
            sessions: addressed(&self.sessions),
            identities: addressed(&self.identities),
            pre_keys: by_id(&self.pre_keys),
            signed_pre_keys: by_id(&self.signed_pre_keys),
            kyber_pre_keys: Vec::new(),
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
    }

    fn receive(&mut self, from: &str, kind: SignalMessageKind, ciphertext: Vec<u8>) -> String {
        let out = decrypt(self.snapshot(), addr(from), kind, ciphertext).unwrap();
        self.commit(out.changes);
        String::from_utf8(out.plaintext).unwrap()
    }

    fn send(&mut self, to: &str, text: &str) -> EncryptOutput {
        let out = encrypt(self.snapshot(), addr(to), text.as_bytes().to_vec()).unwrap();
        self.commit(out.changes.clone());
        out
    }

    fn session(&self, peer: &str) -> SessionInfo {
        session_info(self.sessions[&(peer.to_owned(), 1)].clone()).unwrap()
    }
}

fn in_flight(fx: &Value, label: &str) -> (SignalMessageKind, Vec<u8>, String) {
    let m = fx["in_flight"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["label"] == label)
        .unwrap();
    let kind = match m["kind"].as_str().unwrap() {
        "prekey" => SignalMessageKind::PreKey,
        _ => SignalMessageKind::Whisper,
    };
    (
        kind,
        b64(&m["ciphertext"]),
        m["plaintext"].as_str().unwrap().to_owned(),
    )
}

#[test]
fn every_dart_record_deserializes() {
    let fx = fixture();
    for (name, d) in fx["devices"].as_object().unwrap() {
        IdentityKeyPair::try_from(b64(&d["identity_key_pair"]).as_slice())
            .unwrap_or_else(|e| panic!("{name} identity pair: {e}"));
        for r in d["identities"].as_array().unwrap() {
            IdentityKey::decode(&b64(&r["record"])).unwrap();
        }
        for r in d["sessions"].as_array().unwrap() {
            let s = SessionRecord::deserialize(&b64(&r["record"])).unwrap();
            assert_eq!(s.session_version().unwrap(), 3, "{name}");
        }
        for r in d["pre_keys"].as_array().unwrap() {
            PreKeyRecord::deserialize(&b64(&r["record"])).unwrap();
        }
        for r in d["signed_pre_keys"].as_array().unwrap() {
            SignedPreKeyRecord::deserialize(&b64(&r["record"])).unwrap();
        }
        for r in d["sender_keys"].as_array().unwrap() {
            SenderKeyRecord::deserialize(&b64(&r["record"]))
                .unwrap_or_else(|e| panic!("{name} sender key: {e}"));
        }
    }
}

#[test]
fn rust_continues_dart_sessions() {
    let fx = fixture();
    let mut alice = Db::load(&fx, "alice");
    let mut bob = Db::load(&fx, "bob");

    // In flight at update time, delivered out of order (skipped message keys
    // from a Dart-written chain).
    for label in ["alice_to_bob_second", "alice_to_bob_first"] {
        let (kind, ct, text) = in_flight(&fx, label);
        assert_eq!(bob.receive("alice", kind, ct), text, "{label}");
    }
    let (kind, ct, text) = in_flight(&fx, "bob_to_alice");
    assert_eq!(alice.receive("bob", kind, ct), text);

    // Both sides now on Rust: the session stays classical (version 3, no
    // SPQR) until it is re-established, which Phase 2 has to do.
    for turn in 0..6 {
        let (from, to, text) = if turn % 2 == 0 {
            (&mut alice, &mut bob, format!("rust turn {turn}"))
        } else {
            (&mut bob, &mut alice, format!("rust turn {turn}"))
        };
        let peer = if turn % 2 == 0 { "bob" } else { "alice" };
        let me = if turn % 2 == 0 { "alice" } else { "bob" };
        let out = from.send(peer, &text);
        assert_eq!(out.kind, SignalMessageKind::Whisper);
        assert_eq!(out.message_version, 3);
        assert_eq!(to.receive(me, out.kind, out.ciphertext), text);
    }
    for (db, peer) in [(&alice, "bob"), (&bob, "alice")] {
        let info = db.session(peer);
        assert_eq!(info.session_version, 3);
        assert!(!info.has_pq_ratchet_state);
    }
}

#[test]
fn rust_accepts_dart_x3dh_prekey_message_against_dart_prekeys() {
    let fx = fixture();
    let mut bob = Db::load(&fx, "bob");
    assert!(bob.pre_keys.contains_key(&102));

    let (kind, ct, text) = in_flight(&fx, "carol_to_bob_prekey");
    assert_eq!(kind, SignalMessageKind::PreKey);
    let out = decrypt(bob.snapshot(), addr("carol"), kind, ct).unwrap();
    assert_eq!(String::from_utf8(out.plaintext.clone()).unwrap(), text);
    assert_eq!(out.changes.removed_pre_key_ids, vec![102]);
    assert_eq!(out.changes.identities.len(), 1);
    bob.commit(out.changes);
    assert_eq!(bob.session("carol").session_version, 3);
    assert!(!bob.pre_keys.contains_key(&102));
}

/// Finding, pinned so a change shows up: Dart 0.7.4 Sender Keys use the old
/// libsignal-protocol-java wire layout (field 1 = uint32 key id), libsignal
/// v0.74.1 expects field 1 = distribution UUID bytes. The stored
/// SenderKeyRecord loads, but neither the distribution message nor a group
/// message from a Dart sender parses, and group messages are signed over
/// those bytes, so they cannot be rewritten in transit. Mixed groups cannot
/// run on libsignal's Sender Keys while Dart devices remain.
#[test]
fn dart_sender_key_wire_format_does_not_parse_in_rust() {
    use libsignal_protocol::{SenderKeyDistributionMessage, SenderKeyMessage};
    let fx = fixture();
    let skdm = b64(&fx["sender_key_distribution"]["message"]);
    assert_eq!(skdm[0], 0x33, "version byte 3 in both layouts");
    assert!(SenderKeyDistributionMessage::try_from(skdm.as_slice()).is_err());
    for g in fx["group_in_flight"].as_array().unwrap() {
        let ct = b64(&g["ciphertext"]);
        assert_eq!(ct[0], 0x33);
        assert!(SenderKeyMessage::try_from(ct.as_slice()).is_err());
    }
}
