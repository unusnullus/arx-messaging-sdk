//! AM-1809 Phase 0 fixture 3 (reader side): libsignal v0.106.2 loads every
//! record libsignal v0.74.1 wrote (../../test/fixtures/rust_v0_74_1_state.json,
//! from rust/tests/generate_v0_74_fixture.rs), decrypts what was in flight
//! and keeps PQ sessions going. Also pins what happens to a classical
//! (X3DH, no SPQR) session: Phase 2 must re-establish those first.
//!
//! Gate for the Phase 2 bump: keep green in CI.

use std::time::SystemTime;

use base64::{engine::general_purpose::STANDARD, Engine};
use futures::executor::block_on;
use libsignal_protocol::*;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../test/fixtures/rust_v0_74_1_state.json"
    ))
    .unwrap()
}

fn b64(v: &Value) -> Vec<u8> {
    STANDARD.decode(v.as_str().unwrap()).unwrap()
}

fn addr(name: &str) -> ProtocolAddress {
    ProtocolAddress::new(name.to_owned(), DeviceId::new(1).unwrap())
}

struct Dev {
    name: String,
    store: InMemSignalProtocolStore,
}

impl Dev {
    fn load(fx: &Value, name: &str) -> Self {
        let d = &fx["devices"][name];
        let pair = IdentityKeyPair::try_from(b64(&d["identity_key_pair"]).as_slice()).unwrap();
        let mut store =
            InMemSignalProtocolStore::new(pair, d["registration_id"].as_u64().unwrap() as u32)
                .unwrap();
        block_on(async {
            for r in d["identities"].as_array().unwrap() {
                let key = IdentityKey::decode(&b64(&r["record"])).unwrap();
                store
                    .save_identity(&addr(r["name"].as_str().unwrap()), &key)
                    .await
                    .unwrap();
            }
            for r in d["sessions"].as_array().unwrap() {
                let s = SessionRecord::deserialize(&b64(&r["record"])).unwrap();
                store
                    .store_session(&addr(r["name"].as_str().unwrap()), &s)
                    .await
                    .unwrap();
            }
            for r in d["pre_keys"].as_array().unwrap() {
                let k = PreKeyRecord::deserialize(&b64(&r["record"])).unwrap();
                let id = r["id"].as_u64().unwrap() as u32;
                store.save_pre_key(id.into(), &k).await.unwrap();
            }
            for r in d["signed_pre_keys"].as_array().unwrap() {
                let k = SignedPreKeyRecord::deserialize(&b64(&r["record"])).unwrap();
                let id = r["id"].as_u64().unwrap() as u32;
                store.save_signed_pre_key(id.into(), &k).await.unwrap();
            }
            for r in d["kyber_pre_keys"].as_array().into_iter().flatten() {
                let k = KyberPreKeyRecord::deserialize(&b64(&r["record"])).unwrap();
                let id = r["id"].as_u64().unwrap() as u32;
                store.save_kyber_pre_key(id.into(), &k).await.unwrap();
            }
            // Dart rows carry no distribution id (its wire format differs).
            for r in d["sender_keys"].as_array().into_iter().flatten() {
                if r.get("distribution_id").is_none() {
                    continue;
                }
                let k = SenderKeyRecord::deserialize(&b64(&r["record"])).unwrap();
                let dist = uuid::Uuid::from_slice(&b64(&r["distribution_id"])).unwrap();
                store
                    .store_sender_key(&addr(r["name"].as_str().unwrap()), dist, &k)
                    .await
                    .unwrap();
            }
        });
        Dev {
            name: name.to_owned(),
            store,
        }
    }

    fn decrypt(
        &mut self,
        from: &str,
        kind: &str,
        ct: &[u8],
    ) -> Result<Vec<u8>, SignalProtocolError> {
        let msg = match kind {
            "prekey" => CiphertextMessage::PreKeySignalMessage(PreKeySignalMessage::try_from(ct)?),
            _ => CiphertextMessage::SignalMessage(SignalMessage::try_from(ct)?),
        };
        let s = &mut self.store;
        block_on(message_decrypt(
            &msg,
            &addr(from),
            &addr(&self.name),
            &mut s.session_store,
            &mut s.identity_store,
            &mut s.pre_key_store,
            &s.signed_pre_key_store,
            &mut s.kyber_pre_key_store,
            &mut rand::rng(),
        ))
    }

    fn encrypt(&mut self, to: &str, text: &str) -> CiphertextMessage {
        let s = &mut self.store;
        block_on(message_encrypt(
            text.as_bytes(),
            &addr(to),
            &addr(&self.name),
            &mut s.session_store,
            &mut s.identity_store,
            SystemTime::now(),
            &mut rand::rng(),
        ))
        .unwrap()
    }

    fn session(&self, peer: &str) -> SessionRecord {
        block_on(self.store.load_session(&addr(peer)))
            .unwrap()
            .unwrap()
    }
}

fn in_flight<'a>(fx: &'a Value, label: &str) -> &'a Value {
    fx["in_flight"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["label"] == label)
        .unwrap()
}

fn deliver(dev: &mut Dev, m: &Value) -> Result<Vec<u8>, SignalProtocolError> {
    dev.decrypt(
        m["from"].as_str().unwrap(),
        m["kind"].as_str().unwrap(),
        &b64(&m["ciphertext"]),
    )
}

fn pq_ok(record: &SessionRecord) -> bool {
    record
        .has_usable_sender_chain(
            SystemTime::now(),
            SessionUsabilityRequirements::EstablishedWithPqxdh | SessionUsabilityRequirements::Spqr,
        )
        .unwrap()
}

#[test]
fn every_record_loads() {
    let fx = fixture();
    for name in fx["devices"].as_object().unwrap().keys() {
        Dev::load(&fx, name);
    }
}

#[test]
fn pq_sessions_continue_on_v0_106() {
    let fx = fixture();
    let mut alice = Dev::load(&fx, "alice");
    let mut bob = Dev::load(&fx, "bob");
    assert!(pq_ok(&alice.session("bob")));
    assert!(pq_ok(&bob.session("alice")));

    for label in ["alice_to_bob_second", "alice_to_bob_first"] {
        let m = in_flight(&fx, label);
        assert_eq!(
            deliver(&mut bob, m).unwrap(),
            m["plaintext"].as_str().unwrap().as_bytes()
        );
    }
    let m = in_flight(&fx, "bob_to_alice");
    assert_eq!(
        deliver(&mut alice, m).unwrap(),
        m["plaintext"].as_str().unwrap().as_bytes()
    );

    for i in 0..6 {
        let (from, to) = if i % 2 == 0 {
            (&mut alice, &mut bob)
        } else {
            (&mut bob, &mut alice)
        };
        let text = format!("v0.106 turn {i}");
        let to_name = to.name.clone();
        let ct = from.encrypt(&to_name, &text);
        assert_eq!(ct.message_type(), CiphertextMessageType::Whisper);
        let from_name = from.name.clone();
        let plain = to.decrypt(&from_name, "whisper", ct.serialize()).unwrap();
        assert_eq!(plain, text.as_bytes());
    }
    assert_eq!(alice.session("bob").session_version().unwrap(), 4);
    assert!(pq_ok(&alice.session("bob")));
}

#[test]
fn pending_pqxdh_first_contacts_decrypt_with_v0_74_kyber_keys() {
    let fx = fixture();
    let mut bob = Dev::load(&fx, "bob");
    for label in [
        "carol_to_bob_pqxdh_one_time",
        "erin_to_bob_pqxdh_last_resort",
    ] {
        let m = in_flight(&fx, label);
        assert_eq!(m["message_version"], 4);
        let plain = deliver(&mut bob, m).unwrap_or_else(|e| panic!("{label}: {e}"));
        assert_eq!(plain, m["plaintext"].as_str().unwrap().as_bytes());
        let from = m["from"].as_str().unwrap();
        assert!(pq_ok(&bob.session(from)), "{label}");
    }
}

#[test]
fn native_sender_keys_written_by_v0_74_decrypt() {
    let fx = fixture();
    let mut bob = Dev::load(&fx, "bob");
    for g in fx["group_in_flight"].as_array().unwrap() {
        let plain = block_on(group_decrypt(
            &b64(&g["ciphertext"]),
            &mut bob.store.sender_key_store,
            &addr("alice"),
        ))
        .unwrap();
        assert_eq!(plain, g["plaintext"].as_str().unwrap().as_bytes());
    }
}

/// What Phase 2 has to clear first: a session that v0.74.1 built with X3DH
/// (the peer's bundle had no Kyber key) is not PQ-usable on v0.106.2, but
/// still carries messages both ways.
#[test]
fn classical_session_from_v0_74_is_not_pq_but_still_works_on_v0_106() {
    let fx = fixture();
    let mut alice = Dev::load(&fx, "alice");
    let record = alice.session("dave");
    assert_eq!(record.session_version().unwrap(), 3);
    assert!(!pq_ok(&record));

    let m = in_flight(&fx, "dave_to_alice_classical");
    let decrypted = deliver(&mut alice, m);
    let encrypted = {
        let s = &mut alice.store;
        block_on(message_encrypt(
            b"reply",
            &addr("dave"),
            &addr("alice"),
            &mut s.session_store,
            &mut s.identity_store,
            SystemTime::now(),
            &mut rand::rng(),
        ))
    };
    // Observed: v0.106.2 keeps an established classical session working in
    // both directions. Only new X3DH sessions are refused, so the Phase 2
    // reset is needed for PQ protection, not to keep messages flowing.
    assert_eq!(
        decrypted.unwrap(),
        m["plaintext"].as_str().unwrap().as_bytes()
    );
    assert_eq!(
        encrypted.unwrap().message_type(),
        CiphertextMessageType::Whisper
    );
}

fn dart_fixture() -> Value {
    serde_json::from_str(include_str!("../../../test/fixtures/dart_0_7_4_state.json")).unwrap()
}

/// A device that skips the v0.74.1 release and jumps from Dart 0.7.4 to
/// v0.106.2 (the minimum app version is meant to prevent this): its
/// established classical sessions still work, but a new X3DH PreKey message
/// from a Dart peer is refused, as the version matrix says.
#[test]
fn dart_records_on_v0_106_keep_sessions_but_refuse_x3dh() {
    let fx = dart_fixture();
    let mut bob = Dev::load(&fx, "bob");
    let find = |label: &str| {
        fx["in_flight"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["label"] == label)
            .unwrap()
            .clone()
    };
    for label in ["alice_to_bob_second", "alice_to_bob_first"] {
        let m = find(label);
        assert_eq!(deliver(&mut bob, &m).unwrap(), m["plaintext"].as_str().unwrap().as_bytes());
    }
    let m = find("carol_to_bob_prekey");
    let err = deliver(&mut bob, &m).unwrap_err();
    eprintln!("x3dh on v0.106.2: {err}");
    assert!(
        matches!(
            err,
            SignalProtocolError::InvalidMessage(..)
                | SignalProtocolError::LegacyCiphertextVersion(..)
        ),
        "{err:?}"
    );
}
