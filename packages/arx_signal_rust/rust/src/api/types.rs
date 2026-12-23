//! Plain data types shared with Dart. Records are libsignal-serialized bytes,
//! the same format the `CypherKey.key` BLOB column holds today.

/// A remote device: Signal `ProtocolAddress` (name + device id, 1..=127).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignalAddress {
    pub name: String,
    pub device_id: u32,
}

#[derive(Clone, Debug)]
pub struct AddressedRecord {
    pub address: SignalAddress,
    pub record: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct IdRecord {
    pub id: u32,
    pub record: Vec<u8>,
}

/// The records one operation may read. Dart loads these inside its per-peer
/// transaction; anything not supplied is treated as absent.
#[derive(Clone, Debug, Default)]
pub struct StoreSnapshot {
    /// Serialized `IdentityKeyPair` of this device.
    pub identity_key_pair: Vec<u8>,
    pub registration_id: u32,
    pub sessions: Vec<AddressedRecord>,
    /// Remote identity public keys (serialized `IdentityKey`, 33 bytes).
    pub identities: Vec<AddressedRecord>,
    pub pre_keys: Vec<IdRecord>,
    pub signed_pre_keys: Vec<IdRecord>,
    pub kyber_pre_keys: Vec<IdRecord>,
}

/// What the operation wrote. Dart commits all of it in the same transaction,
/// or none of it.
#[derive(Clone, Debug, Default)]
pub struct StoreChanges {
    pub sessions: Vec<AddressedRecord>,
    pub identities: Vec<AddressedRecord>,
    /// Addresses whose identity key changed (a subset of `identities`).
    pub replaced_identities: Vec<SignalAddress>,
    pub pre_keys: Vec<IdRecord>,
    /// One-time EC prekeys consumed by an incoming PreKey message.
    pub removed_pre_key_ids: Vec<u32>,
    pub signed_pre_keys: Vec<IdRecord>,
    pub kyber_pre_keys: Vec<IdRecord>,
    /// Kyber prekeys consumed by an incoming PQXDH message. Dart deletes
    /// one-time keys and keeps the last-resort key.
    pub used_kyber_pre_key_ids: Vec<u32>,
}

/// A freshly generated key: the record to store plus the public parts the
/// backend needs for upload.
#[derive(Clone, Debug)]
pub struct GeneratedKey {
    pub id: u32,
    pub record: Vec<u8>,
    pub public_key: Vec<u8>,
    /// XEdDSA signature by the identity key; empty for one-time EC prekeys.
    pub signature: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct GeneratedIdentity {
    /// Serialized `IdentityKeyPair` (stored locally, never uploaded).
    pub key_pair: Vec<u8>,
    /// Serialized `IdentityKey` (33 bytes, 0x05 prefix).
    pub public_key: Vec<u8>,
}

/// A remote device's prekey bundle as served by the backend. The Kyber fields
/// are absent for Dart 0.7.4 devices; such a bundle is refused with
/// [`SignalErrorKind::MissingKyberPreKey`].
#[derive(Clone, Debug)]
pub struct PreKeyBundleInput {
    pub registration_id: u32,
    pub device_id: u32,
    pub pre_key_id: Option<u32>,
    pub pre_key_public: Option<Vec<u8>>,
    pub signed_pre_key_id: u32,
    pub signed_pre_key_public: Vec<u8>,
    pub signed_pre_key_signature: Vec<u8>,
    pub identity_key: Vec<u8>,
    pub kyber_pre_key_id: Option<u32>,
    pub kyber_pre_key_public: Option<Vec<u8>>,
    pub kyber_pre_key_signature: Option<Vec<u8>>,
}

/// Wire message type, matching libsignal's `CiphertextMessageType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignalMessageKind {
    /// `SignalMessage` (type 2).
    Whisper,
    /// `PreKeySignalMessage` (type 3).
    PreKey,
}

#[derive(Clone, Debug)]
pub struct EncryptOutput {
    pub kind: SignalMessageKind,
    /// 3 = X3DH / classical, 4 = PQXDH + SPQR.
    pub message_version: u8,
    pub ciphertext: Vec<u8>,
    pub changes: StoreChanges,
}

#[derive(Clone, Debug)]
pub struct DecryptOutput {
    pub plaintext: Vec<u8>,
    pub changes: StoreChanges,
}

#[derive(Clone, Debug)]
pub struct SessionInfo {
    /// 3 = X3DH / classical, 4 = PQXDH. 0 when the record holds only retired
    /// sessions, which still decrypt.
    pub session_version: u32,
    /// True when the current state carries SPQR state. A session that fell back
    /// to the classical double ratchet must be re-established before Phase 2.
    pub has_pq_ratchet_state: bool,
    /// False when libsignal will refuse to encrypt on this session: there is no
    /// active session, it has no sender chain, or its first message was never answered and it is older
    /// than libsignal's limit for unacknowledged sessions (30 days). A session
    /// libsignal_protocol_dart 0.7.4 started and the peer never answered
    /// carries no creation time, so it always counts as too old. The caller
    /// starts a new session from a fresh bundle; the old one still decrypts.
    pub can_encrypt: bool,
}

/// Error classes matching signal_crypto's existing failure handling
/// (`decrypt_failure_classifier.dart`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignalErrorKind {
    InvalidMessage,
    NoSession,
    DuplicateMessage,
    UntrustedIdentity,
    InvalidKeyId,
    InvalidKey,
    InvalidArgument,
    Internal,
    /// A new session was asked for without a Kyber prekey: a bundle that has
    /// none, or an incoming X3DH PreKey message. Nothing is written; the peer
    /// has to publish Kyber prekeys (update its app).
    MissingKyberPreKey,
}

#[derive(Clone, Debug)]
pub struct SignalBridgeError {
    pub kind: SignalErrorKind,
    pub message: String,
}

impl std::fmt::Display for SignalBridgeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.kind, self.message)
    }
}

impl std::error::Error for SignalBridgeError {}

/// What an incoming 1:1 payload is, read from its bytes without touching any
/// session state. For a PreKey message it also names the local keys the
/// decrypt will need, so Dart loads exactly those records.
#[derive(Clone, Debug)]
pub struct CiphertextInfo {
    pub kind: SignalMessageKind,
    /// 3 = X3DH / classical, 4 = PQXDH + SPQR.
    pub message_version: u8,
    /// PreKey messages only.
    pub registration_id: Option<u32>,
    pub pre_key_id: Option<u32>,
    pub signed_pre_key_id: Option<u32>,
    pub kyber_pre_key_id: Option<u32>,
    /// The sender's claimed identity key (33 bytes), PreKey messages only.
    pub identity_key: Option<Vec<u8>>,
}

/// Public parts of a stored prekey record (one-time EC, signed EC or Kyber).
#[derive(Clone, Debug)]
pub struct KeyRecordInfo {
    pub id: u32,
    pub public_key: Vec<u8>,
    /// Empty for one-time EC prekeys.
    pub signature: Vec<u8>,
}
