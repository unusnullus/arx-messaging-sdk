//! XEdDSA signing with the identity key (Phase 0 spike 4).
//!
//! Group ledger signatures, group roles and Nexo confirmations are signed by
//! the identity key with libsignal_protocol_dart's `Curve.calculateSignature`
//! and stored long term, so signatures from either side must verify on the
//! other. XEdDSA signatures are randomised: equality of bytes is never the
//! check, verification is.

use libsignal_protocol::{
    IdentityKey, IdentityKeyPair, PrivateKey, PublicKey, SignalProtocolError,
};

use super::types::SignalBridgeError;

/// Sign `message` with the private half of a serialized `IdentityKeyPair`.
/// Returns a 64-byte XEdDSA signature.
/// flutter_rust_bridge:sync
pub fn identity_sign(
    identity_key_pair: Vec<u8>,
    message: Vec<u8>,
) -> Result<Vec<u8>, SignalBridgeError> {
    let identity = IdentityKeyPair::try_from(identity_key_pair.as_slice())?;
    sign_with(identity.private_key(), &message)
}

/// Sign with a raw 32-byte Curve25519 private key (the form Dart's
/// `ECPrivateKey.serialize()` produces).
/// flutter_rust_bridge:sync
pub fn private_key_sign(
    private_key: Vec<u8>,
    message: Vec<u8>,
) -> Result<Vec<u8>, SignalBridgeError> {
    let key = PrivateKey::deserialize(&private_key).map_err(SignalProtocolError::from)?;
    sign_with(&key, &message)
}

fn sign_with(key: &PrivateKey, message: &[u8]) -> Result<Vec<u8>, SignalBridgeError> {
    Ok(key
        .calculate_signature(message, &mut rand::rng())
        .map_err(SignalProtocolError::from)?
        .into_vec())
}

/// Verify an XEdDSA signature against a serialized public key: 33 bytes with
/// the 0x05 type prefix (`IdentityKey` / `ECPublicKey.serialize()`).
/// A malformed key is an error; a wrong signature is `false`.
/// flutter_rust_bridge:sync
pub fn identity_verify(
    public_key: Vec<u8>,
    message: Vec<u8>,
    signature: Vec<u8>,
) -> Result<bool, SignalBridgeError> {
    let key = IdentityKey::decode(&public_key)?;
    Ok(key.public_key().verify_signature(&message, &signature))
}

/// Public key (33 bytes, 0x05 prefix) of a raw 32-byte private key.
/// flutter_rust_bridge:sync
pub fn public_key_of(private_key: Vec<u8>) -> Result<Vec<u8>, SignalBridgeError> {
    let key = PrivateKey::deserialize(&private_key).map_err(SignalProtocolError::from)?;
    let public: PublicKey = key.public_key().map_err(SignalProtocolError::from)?;
    Ok(public.serialize().into_vec())
}
