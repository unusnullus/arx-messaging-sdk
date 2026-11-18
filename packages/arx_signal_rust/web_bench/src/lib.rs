//! Browser benchmark for the libsignal v0.74.1 bridge crate, through a plain
//! wasm-bindgen export (no flutter_rust_bridge, no threads). Same work as the
//! spike 1 device table: key generation for two devices, a PQXDH handshake,
//! and 41 messages; plus 100 one-time prekeys on their own.

use arx_signal_rust::api::protocol::*;
use arx_signal_rust::api::types::*;
use wasm_bindgen::prelude::*;

fn now() -> f64 {
    js_sys::Date::now()
}

fn perf_now() -> f64 {
    js_sys::Reflect::get(&js_sys::global(), &"performance".into())
        .ok()
        .and_then(|p| {
            let f = js_sys::Reflect::get(&p, &"now".into()).ok()?;
            js_sys::Function::from(f).call0(&p).ok()?.as_f64()
        })
        .unwrap_or_else(now)
}

struct Dev {
    address: SignalAddress,
    identity: GeneratedIdentity,
    registration_id: u32,
    sessions: Vec<AddressedRecord>,
    identities: Vec<AddressedRecord>,
    pre_keys: Vec<IdRecord>,
    signed: GeneratedKey,
    kyber: Vec<IdRecord>,
    pre_pub: GeneratedKey,
    kyber_pub: GeneratedKey,
}

impl Dev {
    fn new(name: &str) -> Dev {
        let identity = generate_identity_key_pair();
        let pre = generate_pre_keys(1, 1).unwrap();
        let signed = generate_signed_pre_key(identity.key_pair.clone(), 1).unwrap();
        let kyber = generate_kyber_pre_keys(identity.key_pair.clone(), 1, 1).unwrap();
        Dev {
            address: SignalAddress { name: name.into(), device_id: 1 },
            registration_id: generate_registration_id(),
            sessions: vec![],
            identities: vec![],
            pre_keys: pre.iter().map(|k| IdRecord { id: k.id, record: k.record.clone() }).collect(),
            kyber: kyber.iter().map(|k| IdRecord { id: k.id, record: k.record.clone() }).collect(),
            pre_pub: pre[0].clone(),
            kyber_pub: kyber[0].clone(),
            signed,
            identity,
        }
    }

    fn bundle(&self) -> PreKeyBundleInput {
        PreKeyBundleInput {
            registration_id: self.registration_id,
            device_id: 1,
            pre_key_id: Some(self.pre_pub.id),
            pre_key_public: Some(self.pre_pub.public_key.clone()),
            signed_pre_key_id: self.signed.id,
            signed_pre_key_public: self.signed.public_key.clone(),
            signed_pre_key_signature: self.signed.signature.clone(),
            identity_key: self.identity.public_key.clone(),
            kyber_pre_key_id: Some(self.kyber_pub.id),
            kyber_pre_key_public: Some(self.kyber_pub.public_key.clone()),
            kyber_pre_key_signature: Some(self.kyber_pub.signature.clone()),
        }
    }

    fn snapshot(&self) -> StoreSnapshot {
        StoreSnapshot {
            identity_key_pair: self.identity.key_pair.clone(),
            registration_id: self.registration_id,
            sessions: self.sessions.clone(),
            identities: self.identities.clone(),
            pre_keys: self.pre_keys.clone(),
            signed_pre_keys: vec![IdRecord { id: 1, record: self.signed.record.clone() }],
            kyber_pre_keys: self.kyber.clone(),
        }
    }

    fn commit(&mut self, c: StoreChanges) {
        for r in c.sessions {
            self.sessions.retain(|s| s.address != r.address);
            self.sessions.push(r);
        }
        for r in c.identities {
            self.identities.retain(|s| s.address != r.address);
            self.identities.push(r);
        }
        self.pre_keys.retain(|k| !c.removed_pre_key_ids.contains(&k.id));
    }
}

/// Runs the benchmark `rounds` times; returns JSON with the median of each
/// step in milliseconds.
#[wasm_bindgen]
pub fn run_bench(rounds: u32) -> String {
    let mut keygen = vec![];
    let mut handshake = vec![];
    let mut messages = vec![];
    let mut prekeys_100 = vec![];
    let mut version = 0;
    for _ in 0..rounds {
        let t0 = perf_now();
        let mut alice = Dev::new("alice");
        let mut bob = Dev::new("bob");
        let t1 = perf_now();
        alice.commit(process_pre_key_bundle(alice.snapshot(), bob.address.clone(), bob.bundle()).unwrap());
        let first = encrypt(alice.snapshot(), bob.address.clone(), b"hello".to_vec()).unwrap();
        alice.commit(first.changes.clone());
        let got = decrypt(bob.snapshot(), alice.address.clone(), first.kind, first.ciphertext.clone()).unwrap();
        bob.commit(got.changes);
        version = first.message_version;
        let t2 = perf_now();
        for i in 0..40 {
            let (from, to) = if i % 2 == 0 { (&mut bob, &mut alice) } else { (&mut alice, &mut bob) };
            let out = encrypt(from.snapshot(), to.address.clone(), format!("m{i}").into_bytes()).unwrap();
            from.commit(out.changes.clone());
            let got = decrypt(to.snapshot(), from.address.clone(), out.kind, out.ciphertext).unwrap();
            to.commit(got.changes);
        }
        let t3 = perf_now();
        let _ = generate_pre_keys(1, 100).unwrap();
        let t4 = perf_now();
        keygen.push(t1 - t0);
        handshake.push(t2 - t1);
        messages.push(t3 - t1);
        prekeys_100.push(t4 - t3);
    }
    let med = |v: &mut Vec<f64>| {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v[v.len() / 2]
    };
    format!(
        r#"{{"rounds":{rounds},"message_version":{version},"keygen_2_devices_ms":{:.1},"pqxdh_handshake_ms":{:.1},"messages_41_total_ms":{:.1},"one_time_prekeys_100_ms":{:.1}}}"#,
        med(&mut keygen),
        med(&mut handshake),
        med(&mut messages),
        med(&mut prekeys_100)
    )
}
