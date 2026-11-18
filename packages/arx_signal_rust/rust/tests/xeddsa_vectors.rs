//! AM-1809 Phase 0 spike 4: XEdDSA signatures made by libsignal_protocol_dart
//! 0.7.4 (test/fixtures/xeddsa_vectors.json) verify in Rust, and Rust
//! signatures over the same keys verify with the same public key.
//!
//! Group ledger, group roles and Nexo confirmations store these signatures
//! long term, so this must hold for every libsignal bump (keep in CI).

use arx_signal_rust::api::signing::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::Value;

fn vectors() -> Vec<Value> {
    let raw = include_str!("../../test/fixtures/xeddsa_vectors.json");
    let doc: Value = serde_json::from_str(raw).unwrap();
    doc["vectors"].as_array().unwrap().clone()
}

fn b64(v: &Value, field: &str) -> Vec<u8> {
    STANDARD.decode(v[field].as_str().unwrap()).unwrap()
}

#[test]
fn dart_signatures_verify_in_rust() {
    let vectors = vectors();
    assert_eq!(vectors.len(), 16);
    for v in &vectors {
        let ok =
            identity_verify(b64(v, "public_key"), b64(v, "message"), b64(v, "signature")).unwrap();
        assert!(ok, "{} / {}", v["shape"], v["message_name"]);
    }
}

#[test]
fn tampered_dart_signatures_fail() {
    for v in vectors() {
        let mut message = b64(&v, "message");
        message.push(0);
        assert!(!identity_verify(b64(&v, "public_key"), message, b64(&v, "signature")).unwrap());

        let mut signature = b64(&v, "signature");
        signature[0] ^= 1;
        assert!(!identity_verify(b64(&v, "public_key"), b64(&v, "message"), signature).unwrap());

        // Rust takes the Edwards sign bit from signature[63]; Dart's verifySig
        // ignores a wrong one only because it overwrites it. A signature that
        // lost the bit (e.g. stored after Dart verified it in place) fails here.
        let mut signature = b64(&v, "signature");
        signature[63] ^= 0x80;
        assert!(!identity_verify(b64(&v, "public_key"), b64(&v, "message"), signature).unwrap());
    }
}

#[test]
fn rust_reads_dart_keys_and_its_signatures_verify() {
    for v in vectors() {
        let public = b64(&v, "public_key");
        // Dart's IdentityKeyPair.serialize() parses as a Rust IdentityKeyPair.
        let sig = identity_sign(b64(&v, "identity_key_pair"), b64(&v, "message")).unwrap();
        assert!(identity_verify(public.clone(), b64(&v, "message"), sig).unwrap());
        // Raw 32-byte private key (group ledger shape) maps to the same public key.
        assert_eq!(public_key_of(b64(&v, "private_key")).unwrap(), public);
        let sig = private_key_sign(b64(&v, "private_key"), b64(&v, "message")).unwrap();
        assert_eq!(sig.len(), 64);
        assert!(identity_verify(public, b64(&v, "message"), sig).unwrap());
    }
}

#[test]
fn malformed_public_key_is_an_error() {
    let v = &vectors()[0];
    let mut public = b64(v, "public_key");
    public[0] = 0x07;
    assert!(identity_verify(public, b64(v, "message"), b64(v, "signature")).is_err());
}
