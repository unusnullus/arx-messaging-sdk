//! AM-1809 — arx_signal_rust in the browser.
//!
//! A thin wasm-bindgen layer over the same API the native apps reach through
//! flutter_rust_bridge (`arx_signal_rust::api`). FRB's web mode needs
//! shared-memory atomics and therefore a cross-origin isolated page
//! (COOP/COEP); this layer needs neither, and runs on one thread.
//!
//! Values cross the boundary as plain JS objects with camelCase keys, bytes as
//! `Uint8Array`, message kinds as `"whisper"` / `"preKey"`. The Dart side
//! (`lib/src/web/`) turns them back into the FRB-generated Dart classes, so
//! callers see one API on every platform. Errors come back as
//! `{err: {kind, message}}`, `kind` the camelCase `SignalErrorKind` name.

use arx_signal_rust::api::{protocol, signing, types as t};
use serde::{Deserialize, Serialize};
use wasm_bindgen::prelude::*;

// ------------------------------------------------------------ boundary types

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Address {
    name: String,
    device_id: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AddressedRecord {
    address: Address,
    #[serde(with = "serde_bytes")]
    record: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdRecord {
    id: u32,
    #[serde(with = "serde_bytes")]
    record: Vec<u8>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoreSnapshot {
    #[serde(with = "serde_bytes")]
    identity_key_pair: Vec<u8>,
    registration_id: u32,
    #[serde(default)]
    sessions: Vec<AddressedRecord>,
    #[serde(default)]
    identities: Vec<AddressedRecord>,
    #[serde(default)]
    pre_keys: Vec<IdRecord>,
    #[serde(default)]
    signed_pre_keys: Vec<IdRecord>,
    #[serde(default)]
    kyber_pre_keys: Vec<IdRecord>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StoreChanges {
    sessions: Vec<AddressedRecord>,
    identities: Vec<AddressedRecord>,
    replaced_identities: Vec<Address>,
    pre_keys: Vec<IdRecord>,
    removed_pre_key_ids: Vec<u32>,
    signed_pre_keys: Vec<IdRecord>,
    kyber_pre_keys: Vec<IdRecord>,
    used_kyber_pre_key_ids: Vec<u32>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GeneratedKey {
    id: u32,
    #[serde(with = "serde_bytes")]
    record: Vec<u8>,
    #[serde(with = "serde_bytes")]
    public_key: Vec<u8>,
    #[serde(with = "serde_bytes")]
    signature: Vec<u8>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GeneratedIdentity {
    #[serde(with = "serde_bytes")]
    key_pair: Vec<u8>,
    #[serde(with = "serde_bytes")]
    public_key: Vec<u8>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PreKeyBundleInput {
    registration_id: u32,
    device_id: u32,
    #[serde(default)]
    pre_key_id: Option<u32>,
    #[serde(default, with = "serde_bytes")]
    pre_key_public: Option<Vec<u8>>,
    signed_pre_key_id: u32,
    #[serde(with = "serde_bytes")]
    signed_pre_key_public: Vec<u8>,
    #[serde(with = "serde_bytes")]
    signed_pre_key_signature: Vec<u8>,
    #[serde(with = "serde_bytes")]
    identity_key: Vec<u8>,
    #[serde(default)]
    kyber_pre_key_id: Option<u32>,
    #[serde(default, with = "serde_bytes")]
    kyber_pre_key_public: Option<Vec<u8>>,
    #[serde(default, with = "serde_bytes")]
    kyber_pre_key_signature: Option<Vec<u8>>,
}

#[derive(Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "camelCase")]
enum Kind {
    Whisper,
    PreKey,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EncryptOutput {
    kind: Kind,
    message_version: u8,
    #[serde(with = "serde_bytes")]
    ciphertext: Vec<u8>,
    changes: StoreChanges,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DecryptOutput {
    #[serde(with = "serde_bytes")]
    plaintext: Vec<u8>,
    changes: StoreChanges,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionInfo {
    session_version: u32,
    has_pq_ratchet_state: bool,
    can_encrypt: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CiphertextInfo {
    kind: Kind,
    message_version: u8,
    registration_id: Option<u32>,
    pre_key_id: Option<u32>,
    signed_pre_key_id: Option<u32>,
    kyber_pre_key_id: Option<u32>,
    identity_key: Option<serde_bytes::ByteBuf>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct KeyRecordInfo {
    id: u32,
    #[serde(with = "serde_bytes")]
    public_key: Vec<u8>,
    #[serde(with = "serde_bytes")]
    signature: Vec<u8>,
}

impl From<t::KeyRecordInfo> for KeyRecordInfo {
    fn from(i: t::KeyRecordInfo) -> Self {
        KeyRecordInfo { id: i.id, public_key: i.public_key, signature: i.signature }
    }
}

#[derive(Serialize)]
struct BridgeError<'a> {
    kind: &'a str,
    message: String,
}

// ------------------------------------------------------------ conversions

impl From<Address> for t::SignalAddress {
    fn from(a: Address) -> Self {
        t::SignalAddress { name: a.name, device_id: a.device_id }
    }
}

impl From<t::SignalAddress> for Address {
    fn from(a: t::SignalAddress) -> Self {
        Address { name: a.name, device_id: a.device_id }
    }
}

impl From<AddressedRecord> for t::AddressedRecord {
    fn from(r: AddressedRecord) -> Self {
        t::AddressedRecord { address: r.address.into(), record: r.record }
    }
}

impl From<t::AddressedRecord> for AddressedRecord {
    fn from(r: t::AddressedRecord) -> Self {
        AddressedRecord { address: r.address.into(), record: r.record }
    }
}

impl From<IdRecord> for t::IdRecord {
    fn from(r: IdRecord) -> Self {
        t::IdRecord { id: r.id, record: r.record }
    }
}

impl From<t::IdRecord> for IdRecord {
    fn from(r: t::IdRecord) -> Self {
        IdRecord { id: r.id, record: r.record }
    }
}

fn map<A, B: From<A>>(v: Vec<A>) -> Vec<B> {
    v.into_iter().map(B::from).collect()
}

impl From<StoreSnapshot> for t::StoreSnapshot {
    fn from(s: StoreSnapshot) -> Self {
        t::StoreSnapshot {
            identity_key_pair: s.identity_key_pair,
            registration_id: s.registration_id,
            sessions: map(s.sessions),
            identities: map(s.identities),
            pre_keys: map(s.pre_keys),
            signed_pre_keys: map(s.signed_pre_keys),
            kyber_pre_keys: map(s.kyber_pre_keys),
        }
    }
}

impl From<t::StoreChanges> for StoreChanges {
    fn from(c: t::StoreChanges) -> Self {
        StoreChanges {
            sessions: map(c.sessions),
            identities: map(c.identities),
            replaced_identities: map(c.replaced_identities),
            pre_keys: map(c.pre_keys),
            removed_pre_key_ids: c.removed_pre_key_ids,
            signed_pre_keys: map(c.signed_pre_keys),
            kyber_pre_keys: map(c.kyber_pre_keys),
            used_kyber_pre_key_ids: c.used_kyber_pre_key_ids,
        }
    }
}

impl From<t::GeneratedKey> for GeneratedKey {
    fn from(k: t::GeneratedKey) -> Self {
        GeneratedKey { id: k.id, record: k.record, public_key: k.public_key, signature: k.signature }
    }
}

impl From<PreKeyBundleInput> for t::PreKeyBundleInput {
    fn from(b: PreKeyBundleInput) -> Self {
        t::PreKeyBundleInput {
            registration_id: b.registration_id,
            device_id: b.device_id,
            pre_key_id: b.pre_key_id,
            pre_key_public: b.pre_key_public,
            signed_pre_key_id: b.signed_pre_key_id,
            signed_pre_key_public: b.signed_pre_key_public,
            signed_pre_key_signature: b.signed_pre_key_signature,
            identity_key: b.identity_key,
            kyber_pre_key_id: b.kyber_pre_key_id,
            kyber_pre_key_public: b.kyber_pre_key_public,
            kyber_pre_key_signature: b.kyber_pre_key_signature,
        }
    }
}

impl From<Kind> for t::SignalMessageKind {
    fn from(k: Kind) -> Self {
        match k {
            Kind::Whisper => t::SignalMessageKind::Whisper,
            Kind::PreKey => t::SignalMessageKind::PreKey,
        }
    }
}

impl From<t::SignalMessageKind> for Kind {
    fn from(k: t::SignalMessageKind) -> Self {
        match k {
            t::SignalMessageKind::Whisper => Kind::Whisper,
            t::SignalMessageKind::PreKey => Kind::PreKey,
        }
    }
}

// ------------------------------------------------------------ plumbing
//
// Every export returns an envelope, `{ok: value}` or `{err: {kind, message}}`,
// and never throws: dart2js and dart2wasm catch JS exceptions differently, an
// envelope reads the same under both.

fn kind_name(kind: t::SignalErrorKind) -> &'static str {
    use t::SignalErrorKind::*;
    match kind {
        InvalidMessage => "invalidMessage",
        NoSession => "noSession",
        DuplicateMessage => "duplicateMessage",
        UntrustedIdentity => "untrustedIdentity",
        InvalidKeyId => "invalidKeyId",
        InvalidKey => "invalidKey",
        InvalidArgument => "invalidArgument",
        Internal => "internal",
        MissingKyberPreKey => "missingKyberPreKey",
    }
}

#[derive(Serialize)]
struct Ok<T> {
    ok: T,
}

#[derive(Serialize)]
struct Err<'a> {
    err: BridgeError<'a>,
}

fn err(kind: &str, message: String) -> JsValue {
    Err { err: BridgeError { kind, message } }
        .serialize(&serde_wasm_bindgen::Serializer::new())
        .unwrap_or_else(|e| JsValue::from_str(&e.to_string()))
}

fn bridge_err(e: t::SignalBridgeError) -> JsValue {
    err(kind_name(e.kind), e.message)
}

fn ok<T: Serialize>(value: T) -> JsValue {
    Ok { ok: value }
        .serialize(&serde_wasm_bindgen::Serializer::new())
        .unwrap_or_else(|e| err("internal", e.to_string()))
}

fn from_js<T: for<'de> Deserialize<'de>>(value: JsValue, what: &str) -> Result<T, JsValue> {
    serde_wasm_bindgen::from_value(value)
        .map_err(|e| err("invalidArgument", format!("{what}: {e}")))
}

fn bytes(v: Vec<u8>) -> serde_bytes::ByteBuf {
    serde_bytes::ByteBuf::from(v)
}

/// Runs `f` and wraps its result in the envelope.
fn envelope<T: Serialize>(f: impl FnOnce() -> Result<T, JsValue>) -> JsValue {
    match f() {
        Result::Ok(v) => ok(v),
        Result::Err(e) => e,
    }
}

fn bridged<T>(r: Result<T, t::SignalBridgeError>) -> Result<T, JsValue> {
    r.map_err(bridge_err)
}

// ------------------------------------------------------------ keys

#[wasm_bindgen(js_name = generateIdentityKeyPair)]
pub fn generate_identity_key_pair() -> JsValue {
    let g = protocol::generate_identity_key_pair();
    ok(GeneratedIdentity { key_pair: g.key_pair, public_key: g.public_key })
}

#[wasm_bindgen(js_name = generateRegistrationId)]
pub fn generate_registration_id() -> JsValue {
    ok(protocol::generate_registration_id())
}

#[wasm_bindgen(js_name = generatePreKeys)]
pub fn generate_pre_keys(start_id: u32, count: u32) -> JsValue {
    envelope(|| Result::Ok(map::<_, GeneratedKey>(bridged(protocol::generate_pre_keys(start_id, count))?)))
}

#[wasm_bindgen(js_name = generateSignedPreKey)]
pub fn generate_signed_pre_key(identity_key_pair: Vec<u8>, id: u32) -> JsValue {
    envelope(|| {
        Result::Ok(GeneratedKey::from(bridged(protocol::generate_signed_pre_key(identity_key_pair, id))?))
    })
}

#[wasm_bindgen(js_name = generateKyberPreKeys)]
pub fn generate_kyber_pre_keys(identity_key_pair: Vec<u8>, start_id: u32, count: u32) -> JsValue {
    envelope(|| {
        Result::Ok(map::<_, GeneratedKey>(bridged(protocol::generate_kyber_pre_keys(
            identity_key_pair,
            start_id,
            count,
        ))?))
    })
}

// ------------------------------------------------------------ sessions

#[wasm_bindgen(js_name = processPreKeyBundle)]
pub fn process_pre_key_bundle(store: JsValue, remote: JsValue, bundle: JsValue) -> JsValue {
    envelope(|| {
        let store: StoreSnapshot = from_js(store, "store")?;
        let remote: Address = from_js(remote, "remote")?;
        let bundle: PreKeyBundleInput = from_js(bundle, "bundle")?;
        let changes =
            bridged(protocol::process_pre_key_bundle(store.into(), remote.into(), bundle.into()))?;
        Result::Ok(StoreChanges::from(changes))
    })
}

#[wasm_bindgen]
pub fn encrypt(store: JsValue, remote: JsValue, plaintext: Vec<u8>) -> JsValue {
    envelope(|| {
        let store: StoreSnapshot = from_js(store, "store")?;
        let remote: Address = from_js(remote, "remote")?;
        let out = bridged(protocol::encrypt(store.into(), remote.into(), plaintext))?;
        Result::Ok(EncryptOutput {
            kind: out.kind.into(),
            message_version: out.message_version,
            ciphertext: out.ciphertext,
            changes: out.changes.into(),
        })
    })
}

#[wasm_bindgen]
pub fn decrypt(store: JsValue, remote: JsValue, kind: JsValue, ciphertext: Vec<u8>) -> JsValue {
    envelope(|| {
        let store: StoreSnapshot = from_js(store, "store")?;
        let remote: Address = from_js(remote, "remote")?;
        let kind: Kind = from_js(kind, "kind")?;
        let out = bridged(protocol::decrypt(store.into(), remote.into(), kind.into(), ciphertext))?;
        Result::Ok(DecryptOutput { plaintext: out.plaintext, changes: out.changes.into() })
    })
}

#[wasm_bindgen(js_name = sessionInfo)]
pub fn session_info(record: Vec<u8>) -> JsValue {
    envelope(|| {
        let info = bridged(protocol::session_info(record))?;
        Result::Ok(SessionInfo {
            session_version: info.session_version,
            has_pq_ratchet_state: info.has_pq_ratchet_state,
            can_encrypt: info.can_encrypt,
        })
    })
}

#[wasm_bindgen(js_name = ciphertextVersion)]
pub fn ciphertext_version(ciphertext: Vec<u8>) -> JsValue {
    envelope(|| bridged(protocol::ciphertext_version(ciphertext)))
}

#[wasm_bindgen(js_name = inspectCiphertext)]
pub fn inspect_ciphertext(ciphertext: Vec<u8>) -> JsValue {
    envelope(|| {
        let info = bridged(protocol::inspect_ciphertext(ciphertext))?;
        Result::Ok(CiphertextInfo {
            kind: info.kind.into(),
            message_version: info.message_version,
            registration_id: info.registration_id,
            pre_key_id: info.pre_key_id,
            signed_pre_key_id: info.signed_pre_key_id,
            kyber_pre_key_id: info.kyber_pre_key_id,
            identity_key: info.identity_key.map(bytes),
        })
    })
}

#[wasm_bindgen(js_name = preKeyRecordInfo)]
pub fn pre_key_record_info(record: Vec<u8>) -> JsValue {
    envelope(|| bridged(protocol::pre_key_record_info(record)).map(KeyRecordInfo::from))
}

#[wasm_bindgen(js_name = signedPreKeyRecordInfo)]
pub fn signed_pre_key_record_info(record: Vec<u8>) -> JsValue {
    envelope(|| bridged(protocol::signed_pre_key_record_info(record)).map(KeyRecordInfo::from))
}

#[wasm_bindgen(js_name = kyberPreKeyRecordInfo)]
pub fn kyber_pre_key_record_info(record: Vec<u8>) -> JsValue {
    envelope(|| bridged(protocol::kyber_pre_key_record_info(record)).map(KeyRecordInfo::from))
}

#[wasm_bindgen(js_name = identityPublicKey)]
pub fn identity_public_key(identity_key_pair: Vec<u8>) -> JsValue {
    envelope(|| bridged(protocol::identity_public_key(identity_key_pair)).map(bytes))
}

// ------------------------------------------------------------ signing

#[wasm_bindgen(js_name = identitySign)]
pub fn identity_sign(identity_key_pair: Vec<u8>, message: Vec<u8>) -> JsValue {
    envelope(|| bridged(signing::identity_sign(identity_key_pair, message)).map(bytes))
}

#[wasm_bindgen(js_name = privateKeySign)]
pub fn private_key_sign(private_key: Vec<u8>, message: Vec<u8>) -> JsValue {
    envelope(|| bridged(signing::private_key_sign(private_key, message)).map(bytes))
}

#[wasm_bindgen(js_name = identityVerify)]
pub fn identity_verify(public_key: Vec<u8>, message: Vec<u8>, signature: Vec<u8>) -> JsValue {
    envelope(|| bridged(signing::identity_verify(public_key, message, signature)))
}

#[wasm_bindgen(js_name = publicKeyOf)]
pub fn public_key_of(private_key: Vec<u8>) -> JsValue {
    envelope(|| bridged(signing::public_key_of(private_key)).map(bytes))
}
