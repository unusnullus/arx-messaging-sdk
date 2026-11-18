//! 1:1 Signal protocol entry points exposed to Dart.
//!
//! Every function is a synchronous call (`flutter_rust_bridge:sync`): an
//! operation takes well under a millisecond to a few milliseconds, the Dart
//! implementation it replaces ran on the calling isolate too, and a
//! synchronous call completes inside a fake-async test zone.
//!
//! Every function is pure with respect to storage: it takes the records it
//! needs ([`StoreSnapshot`]) and returns the records to write
//! ([`StoreChanges`]). Dart owns persistence and transactions.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::executor::block_on;
use libsignal_protocol::{
    kem, message_decrypt, message_encrypt, process_prekey_bundle, CiphertextMessage,
    GenericSignedPreKey, IdentityKey, IdentityKeyPair, KeyPair, KyberPreKeyRecord, PreKeyBundle,
    PreKeyRecord, PreKeySignalMessage, PublicKey, SessionRecord, SignalMessage,
    SignalProtocolError, SignedPreKeyRecord, Timestamp, UsePQRatchet,
};

use super::types::*;
use crate::clock::{now, now_millis};
use crate::store::{to_protocol_address, SnapshotStore};

/// Kyber1024 (key type 0x08): the KEM v0.74.1 through v0.106.2 all accept, so
/// keys generated in step 1 carry into step 2.
const KYBER_KEY_TYPE: kem::KeyType = kem::KeyType::Kyber1024;

fn invalid_argument(message: impl Into<String>) -> SignalBridgeError {
    SignalBridgeError {
        kind: SignalErrorKind::InvalidArgument,
        message: message.into(),
    }
}

#[allow(dead_code)]
fn system_time(epoch_millis: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(epoch_millis)
}

// ---------------------------------------------------------------- keys

/// New identity key pair for a new installation.
/// flutter_rust_bridge:sync
pub fn generate_identity_key_pair() -> GeneratedIdentity {
    let pair = IdentityKeyPair::generate(&mut rand::rng());
    GeneratedIdentity {
        key_pair: pair.serialize().into_vec(),
        public_key: pair.identity_key().serialize().into_vec(),
    }
}

/// Registration id in libsignal's usual 14-bit range (1..=16380).
/// flutter_rust_bridge:sync
pub fn generate_registration_id() -> u32 {
    use rand::Rng;
    rand::rng().random_range(1..=16380)
}

/// `count` one-time EC prekeys with ids `start_id..start_id+count`.
/// flutter_rust_bridge:sync
pub fn generate_pre_keys(
    start_id: u32,
    count: u32,
) -> Result<Vec<GeneratedKey>, SignalBridgeError> {
    let mut rng = rand::rng();
    (0..count)
        .map(|i| {
            let id = start_id
                .checked_add(i)
                .ok_or_else(|| invalid_argument("prekey id overflow"))?;
            let pair = KeyPair::generate(&mut rng);
            let record = PreKeyRecord::new(id.into(), &pair);
            Ok(GeneratedKey {
                id,
                record: record.serialize()?,
                public_key: pair.public_key.serialize().into_vec(),
                signature: Vec::new(),
            })
        })
        .collect()
}

/// flutter_rust_bridge:sync
pub fn generate_signed_pre_key(
    identity_key_pair: Vec<u8>,
    id: u32,
) -> Result<GeneratedKey, SignalBridgeError> {
    let identity = IdentityKeyPair::try_from(identity_key_pair.as_slice())?;
    let mut rng = rand::rng();
    let pair = KeyPair::generate(&mut rng);
    let public = pair.public_key.serialize();
    let signature = identity
        .private_key()
        .calculate_signature(&public, &mut rng)
        .map_err(SignalProtocolError::from)?
        .into_vec();
    let record = SignedPreKeyRecord::new(
        id.into(),
        Timestamp::from_epoch_millis(now_millis()),
        &pair,
        &signature,
    );
    Ok(GeneratedKey {
        id,
        record: record.serialize()?,
        public_key: public.into_vec(),
        signature,
    })
}

/// `count` signed Kyber1024 prekeys with ids `start_id..start_id+count`. The
/// same call makes the last-resort key (count = 1); which is which is Dart's
/// bookkeeping.
/// flutter_rust_bridge:sync
pub fn generate_kyber_pre_keys(
    identity_key_pair: Vec<u8>,
    start_id: u32,
    count: u32,
) -> Result<Vec<GeneratedKey>, SignalBridgeError> {
    let identity = IdentityKeyPair::try_from(identity_key_pair.as_slice())?;
    (0..count)
        .map(|i| {
            let id = start_id
                .checked_add(i)
                .ok_or_else(|| invalid_argument("kyber prekey id overflow"))?;
            // Not KyberPreKeyRecord::generate: it reads SystemTime::now(),
            // which panics in the browser.
            let mut rng = rand::rng();
            let key_pair = kem::KeyPair::generate(KYBER_KEY_TYPE, &mut rng);
            let signature = identity
                .private_key()
                .calculate_signature(&key_pair.public_key.serialize(), &mut rng)
                .map_err(SignalProtocolError::from)?
                .into_vec();
            let record = KyberPreKeyRecord::new(
                id.into(),
                Timestamp::from_epoch_millis(now_millis()),
                &key_pair,
                &signature,
            );
            Ok(GeneratedKey {
                id,
                public_key: record.public_key()?.serialize().into_vec(),
                signature: record.signature()?,
                record: record.serialize()?,
            })
        })
        .collect()
}

// ---------------------------------------------------------------- sessions

/// Start a session from a remote bundle. PQXDH when the bundle has a Kyber key,
/// X3DH otherwise. The SPQR ratchet is always requested; with a Dart peer it
/// falls back per session to the classical double ratchet.
/// flutter_rust_bridge:sync
pub fn process_pre_key_bundle(
    store: StoreSnapshot,
    remote: SignalAddress,
    bundle: PreKeyBundleInput,
) -> Result<StoreChanges, SignalBridgeError> {
    let mut store = SnapshotStore::new(store)?;
    let address = to_protocol_address(&remote);

    let pre_key = match (bundle.pre_key_id, bundle.pre_key_public) {
        (Some(id), Some(key)) => Some((
            id.into(),
            PublicKey::deserialize(&key).map_err(SignalProtocolError::from)?,
        )),
        (None, None) => None,
        _ => {
            return Err(invalid_argument(
                "pre_key_id and pre_key_public go together",
            ))
        }
    };
    let mut prekey_bundle = PreKeyBundle::new(
        bundle.registration_id,
        bundle.device_id.into(),
        pre_key,
        bundle.signed_pre_key_id.into(),
        PublicKey::deserialize(&bundle.signed_pre_key_public).map_err(SignalProtocolError::from)?,
        bundle.signed_pre_key_signature,
        IdentityKey::decode(&bundle.identity_key)?,
    )?;
    match (
        bundle.kyber_pre_key_id,
        bundle.kyber_pre_key_public,
        bundle.kyber_pre_key_signature,
    ) {
        (Some(id), Some(key), Some(signature)) => {
            prekey_bundle = prekey_bundle.with_kyber_pre_key(
                id.into(),
                kem::PublicKey::deserialize(&key)?,
                signature,
            );
        }
        (None, None, None) => {}
        _ => {
            return Err(invalid_argument(
                "kyber prekey id, key and signature go together",
            ))
        }
    }

    block_on(async {
        process_prekey_bundle(
            &address,
            &mut store.session,
            &mut store.identity,
            &prekey_bundle,
            now(),
            &mut rand::rng(),
            UsePQRatchet::Yes,
        )
        .await
    })?;
    Ok(store.into_changes()?)
}

/// flutter_rust_bridge:sync
pub fn encrypt(
    store: StoreSnapshot,
    remote: SignalAddress,
    plaintext: Vec<u8>,
) -> Result<EncryptOutput, SignalBridgeError> {
    let mut store = SnapshotStore::new(store)?;
    let address = to_protocol_address(&remote);
    let message = block_on(async {
        message_encrypt(
            &plaintext,
            &address,
            &mut store.session,
            &mut store.identity,
            now(),
            &mut rand::rng(),
        )
        .await
    })?;
    let (kind, message_version, ciphertext) = match message {
        CiphertextMessage::SignalMessage(m) => (
            SignalMessageKind::Whisper,
            m.message_version(),
            m.serialized().to_vec(),
        ),
        CiphertextMessage::PreKeySignalMessage(m) => (
            SignalMessageKind::PreKey,
            m.message_version(),
            m.serialized().to_vec(),
        ),
        other => {
            return Err(SignalBridgeError {
                kind: SignalErrorKind::Internal,
                message: format!("unexpected message type {:?}", other.message_type()),
            })
        }
    };
    Ok(EncryptOutput {
        kind,
        message_version,
        ciphertext,
        changes: store.into_changes()?,
    })
}

/// Decrypt by explicit message type (no parse-and-fall-back).
/// flutter_rust_bridge:sync
pub fn decrypt(
    store: StoreSnapshot,
    remote: SignalAddress,
    kind: SignalMessageKind,
    ciphertext: Vec<u8>,
) -> Result<DecryptOutput, SignalBridgeError> {
    let mut store = SnapshotStore::new(store)?;
    let address = to_protocol_address(&remote);
    let message = match kind {
        SignalMessageKind::Whisper => {
            CiphertextMessage::SignalMessage(SignalMessage::try_from(ciphertext.as_slice())?)
        }
        SignalMessageKind::PreKey => CiphertextMessage::PreKeySignalMessage(
            PreKeySignalMessage::try_from(ciphertext.as_slice())?,
        ),
    };
    let plaintext = block_on(async {
        message_decrypt(
            &message,
            &address,
            &mut store.session,
            &mut store.identity,
            &mut store.pre_key,
            &store.signed_pre_key,
            &mut store.kyber_pre_key,
            &mut rand::rng(),
            UsePQRatchet::Yes,
        )
        .await
    })?;
    Ok(DecryptOutput {
        plaintext,
        changes: store.into_changes()?,
    })
}

/// Version and SPQR status of a stored session record (rollout metrics and
/// the Phase 2 "re-establish classical sessions" check).
/// flutter_rust_bridge:sync
pub fn session_info(record: Vec<u8>) -> Result<SessionInfo, SignalBridgeError> {
    let record = SessionRecord::deserialize(&record)?;
    Ok(SessionInfo {
        session_version: record.session_version()?,
        has_pq_ratchet_state: record
            .current_pq_state()
            .map(|s| !s.is_empty())
            .unwrap_or(false),
        can_encrypt: record.has_usable_sender_chain(now())?,
    })
}

/// Classify an incoming payload by its first byte instead of trying to parse
/// it both ways. Returns the message version (high nibble).
/// flutter_rust_bridge:sync
pub fn ciphertext_version(ciphertext: Vec<u8>) -> Result<u8, SignalBridgeError> {
    ciphertext
        .first()
        .map(|b| b >> 4)
        .ok_or_else(|| invalid_argument("empty ciphertext"))
}

/// Classify an incoming payload from its structure, without running any
/// crypto or reading a session: a PreKey message and a whisper differ in the
/// wire type of their first field, so exactly one of the two parses. Fails
/// with `InvalidMessage` when neither does (malformed bytes).
/// flutter_rust_bridge:sync
pub fn inspect_ciphertext(ciphertext: Vec<u8>) -> Result<CiphertextInfo, SignalBridgeError> {
    if let Ok(m) = PreKeySignalMessage::try_from(ciphertext.as_slice()) {
        return Ok(CiphertextInfo {
            kind: SignalMessageKind::PreKey,
            message_version: m.message_version(),
            registration_id: Some(m.registration_id()),
            pre_key_id: m.pre_key_id().map(u32::from),
            signed_pre_key_id: Some(m.signed_pre_key_id().into()),
            kyber_pre_key_id: m.kyber_pre_key_id().map(u32::from),
            identity_key: Some(m.identity_key().serialize().into_vec()),
        });
    }
    let m = SignalMessage::try_from(ciphertext.as_slice())?;
    Ok(CiphertextInfo {
        kind: SignalMessageKind::Whisper,
        message_version: m.message_version(),
        registration_id: None,
        pre_key_id: None,
        signed_pre_key_id: None,
        kyber_pre_key_id: None,
        identity_key: None,
    })
}

// ---------------------------------------------------------------- records

/// Public key of a stored one-time EC prekey record.
/// flutter_rust_bridge:sync
pub fn pre_key_record_info(record: Vec<u8>) -> Result<KeyRecordInfo, SignalBridgeError> {
    let record = PreKeyRecord::deserialize(&record)?;
    Ok(KeyRecordInfo {
        id: record.id()?.into(),
        public_key: record.public_key()?.serialize().into_vec(),
        signature: Vec::new(),
    })
}

/// Public key and signature of a stored signed prekey record (written by
/// this crate or by libsignal_protocol_dart 0.7.4).
/// flutter_rust_bridge:sync
pub fn signed_pre_key_record_info(record: Vec<u8>) -> Result<KeyRecordInfo, SignalBridgeError> {
    let record = SignedPreKeyRecord::deserialize(&record)?;
    Ok(KeyRecordInfo {
        id: record.id()?.into(),
        public_key: record.public_key()?.serialize().into_vec(),
        signature: record.signature()?,
    })
}

/// Public key and signature of a stored Kyber prekey record: what a rotation
/// re-sends for a last-resort key it is not replacing.
/// flutter_rust_bridge:sync
pub fn kyber_pre_key_record_info(record: Vec<u8>) -> Result<KeyRecordInfo, SignalBridgeError> {
    let record = KyberPreKeyRecord::deserialize(&record)?;
    Ok(KeyRecordInfo {
        id: record.id()?.into(),
        public_key: record.public_key()?.serialize().into_vec(),
        signature: record.signature()?,
    })
}

/// Public identity key (33 bytes, 0x05 prefix) of a serialized `IdentityKeyPair`.
/// flutter_rust_bridge:sync
pub fn identity_public_key(identity_key_pair: Vec<u8>) -> Result<Vec<u8>, SignalBridgeError> {
    let pair = IdentityKeyPair::try_from(identity_key_pair.as_slice())?;
    Ok(pair.identity_key().serialize().into_vec())
}
