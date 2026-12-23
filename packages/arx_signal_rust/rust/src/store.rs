//! In-memory libsignal stores built from a [`StoreSnapshot`] that record every
//! write as a [`StoreChanges`].
//!
//! Store model (AM-1809 Phase 0): Dart loads the records an operation needs,
//! Rust runs synchronously against these stores, and Dart commits the returned
//! changes inside its existing per-peer SQLite transaction. There are no
//! Rust→Dart callbacks, so a failed operation leaves the Dart database untouched.
//!
//! libsignal takes each store as a separate `&mut dyn …Store`, so the snapshot
//! is split into one sub-store per trait.

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use libsignal_protocol::{
    DeviceId, Direction, GenericSignedPreKey, IdentityChange, IdentityKey, IdentityKeyPair,
    IdentityKeyStore, KyberPreKeyId, KyberPreKeyRecord, KyberPreKeyStore, PreKeyId, PreKeyRecord,
    PreKeyStore, ProtocolAddress, PublicKey, SessionRecord, SessionStore, SignalProtocolError,
    SignedPreKeyId, SignedPreKeyRecord, SignedPreKeyStore,
};

use crate::api::types::{AddressedRecord, IdRecord, SignalAddress, StoreChanges, StoreSnapshot};

type Result<T> = std::result::Result<T, SignalProtocolError>;

/// `None` outside libsignal's 1..=127.
pub(crate) fn to_device_id(device_id: u32) -> Option<DeviceId> {
    DeviceId::new(u8::try_from(device_id).ok()?).ok()
}

pub(crate) fn to_protocol_address(address: &SignalAddress) -> Option<ProtocolAddress> {
    Some(ProtocolAddress::new(
        address.name.clone(),
        to_device_id(address.device_id)?,
    ))
}

fn stored_address(address: &SignalAddress) -> Result<ProtocolAddress> {
    to_protocol_address(address)
        .ok_or_else(|| SignalProtocolError::InvalidArgument("device id is out of range".to_owned()))
}

fn to_signal_address(address: &ProtocolAddress) -> SignalAddress {
    SignalAddress {
        name: address.name().to_owned(),
        device_id: address.device_id().into(),
    }
}

pub(crate) struct SnapshotStore {
    pub identity: IdentityPart,
    pub session: SessionPart,
    pub pre_key: PreKeyPart,
    pub signed_pre_key: SignedPreKeyPart,
    pub kyber_pre_key: KyberPreKeyPart,
}

impl SnapshotStore {
    pub(crate) fn new(snapshot: StoreSnapshot) -> Result<Self> {
        let mut identities = BTreeMap::new();
        for r in snapshot.identities {
            identities.insert(stored_address(&r.address)?, IdentityKey::decode(&r.record)?);
        }
        let mut sessions = BTreeMap::new();
        for r in snapshot.sessions {
            sessions.insert(
                stored_address(&r.address)?,
                SessionRecord::deserialize(&r.record)?,
            );
        }
        let mut pre_keys = BTreeMap::new();
        for r in snapshot.pre_keys {
            pre_keys.insert(r.id.into(), PreKeyRecord::deserialize(&r.record)?);
        }
        let mut signed_pre_keys = BTreeMap::new();
        for r in snapshot.signed_pre_keys {
            signed_pre_keys.insert(r.id.into(), SignedPreKeyRecord::deserialize(&r.record)?);
        }
        let mut kyber_pre_keys = BTreeMap::new();
        for r in snapshot.kyber_pre_keys {
            kyber_pre_keys.insert(r.id.into(), KyberPreKeyRecord::deserialize(&r.record)?);
        }
        Ok(Self {
            identity: IdentityPart {
                key_pair: IdentityKeyPair::try_from(snapshot.identity_key_pair.as_slice())?,
                registration_id: snapshot.registration_id,
                identities,
                written: BTreeSet::new(),
                replaced: BTreeSet::new(),
            },
            session: SessionPart {
                sessions,
                written: BTreeSet::new(),
            },
            pre_key: PreKeyPart {
                pre_keys,
                written: BTreeSet::new(),
                removed: BTreeSet::new(),
            },
            signed_pre_key: SignedPreKeyPart {
                signed_pre_keys,
                written: BTreeSet::new(),
            },
            kyber_pre_key: KyberPreKeyPart {
                kyber_pre_keys,
                written: BTreeSet::new(),
                used: BTreeSet::new(),
            },
        })
    }

    /// Everything written during the operation, ready for Dart to commit.
    pub(crate) fn into_changes(self) -> Result<StoreChanges> {
        let mut changes = StoreChanges::default();
        for address in &self.session.written {
            changes.sessions.push(AddressedRecord {
                address: to_signal_address(address),
                record: self.session.sessions[address].serialize()?,
            });
        }
        for address in &self.identity.written {
            changes.identities.push(AddressedRecord {
                address: to_signal_address(address),
                record: self.identity.identities[address].serialize().into_vec(),
            });
        }
        changes.replaced_identities = self
            .identity
            .replaced
            .iter()
            .map(to_signal_address)
            .collect();
        for id in &self.pre_key.written {
            changes.pre_keys.push(IdRecord {
                id: (*id).into(),
                record: self.pre_key.pre_keys[id].serialize()?,
            });
        }
        changes.removed_pre_key_ids = self.pre_key.removed.iter().map(|id| (*id).into()).collect();
        for id in &self.signed_pre_key.written {
            changes.signed_pre_keys.push(IdRecord {
                id: (*id).into(),
                record: self.signed_pre_key.signed_pre_keys[id].serialize()?,
            });
        }
        for id in &self.kyber_pre_key.written {
            changes.kyber_pre_keys.push(IdRecord {
                id: (*id).into(),
                record: self.kyber_pre_key.kyber_pre_keys[id].serialize()?,
            });
        }
        changes.used_kyber_pre_key_ids = self
            .kyber_pre_key
            .used
            .iter()
            .map(|id| (*id).into())
            .collect();
        Ok(changes)
    }
}

// ---------------------------------------------------------------- identity

pub(crate) struct IdentityPart {
    key_pair: IdentityKeyPair,
    registration_id: u32,
    identities: BTreeMap<ProtocolAddress, IdentityKey>,
    written: BTreeSet<ProtocolAddress>,
    replaced: BTreeSet<ProtocolAddress>,
}

#[async_trait(?Send)]
impl IdentityKeyStore for IdentityPart {
    async fn get_identity_key_pair(&self) -> Result<IdentityKeyPair> {
        Ok(self.key_pair)
    }

    async fn get_local_registration_id(&self) -> Result<u32> {
        Ok(self.registration_id)
    }

    async fn save_identity(
        &mut self,
        address: &ProtocolAddress,
        identity: &IdentityKey,
    ) -> Result<IdentityChange> {
        let change = match self.identities.get(address) {
            Some(existing) if existing == identity => return Ok(IdentityChange::NewOrUnchanged),
            Some(_) => {
                self.replaced.insert(address.clone());
                IdentityChange::ReplacedExisting
            }
            None => IdentityChange::NewOrUnchanged,
        };
        self.identities.insert(address.clone(), *identity);
        self.written.insert(address.clone());
        Ok(change)
    }

    /// Trust on first use, as the Dart store does today: unknown or unchanged
    /// keys are trusted; a changed key is untrusted until Dart saves it (the
    /// existing TOFU retry in session_service.dart).
    async fn is_trusted_identity(
        &self,
        address: &ProtocolAddress,
        identity: &IdentityKey,
        _direction: Direction,
    ) -> Result<bool> {
        Ok(self
            .identities
            .get(address)
            .is_none_or(|known| known == identity))
    }

    async fn get_identity(&self, address: &ProtocolAddress) -> Result<Option<IdentityKey>> {
        Ok(self.identities.get(address).copied())
    }
}

// ---------------------------------------------------------------- sessions

pub(crate) struct SessionPart {
    sessions: BTreeMap<ProtocolAddress, SessionRecord>,
    written: BTreeSet<ProtocolAddress>,
}

#[async_trait(?Send)]
impl SessionStore for SessionPart {
    async fn load_session(&self, address: &ProtocolAddress) -> Result<Option<SessionRecord>> {
        Ok(self.sessions.get(address).cloned())
    }

    async fn store_session(
        &mut self,
        address: &ProtocolAddress,
        record: &SessionRecord,
    ) -> Result<()> {
        self.sessions.insert(address.clone(), record.clone());
        self.written.insert(address.clone());
        Ok(())
    }
}

// ---------------------------------------------------------------- prekeys

pub(crate) struct PreKeyPart {
    pre_keys: BTreeMap<PreKeyId, PreKeyRecord>,
    written: BTreeSet<PreKeyId>,
    removed: BTreeSet<PreKeyId>,
}

#[async_trait(?Send)]
impl PreKeyStore for PreKeyPart {
    async fn get_pre_key(&self, id: PreKeyId) -> Result<PreKeyRecord> {
        self.pre_keys
            .get(&id)
            .cloned()
            .ok_or(SignalProtocolError::InvalidPreKeyId)
    }

    async fn save_pre_key(&mut self, id: PreKeyId, record: &PreKeyRecord) -> Result<()> {
        self.pre_keys.insert(id, record.clone());
        self.removed.remove(&id);
        self.written.insert(id);
        Ok(())
    }

    async fn remove_pre_key(&mut self, id: PreKeyId) -> Result<()> {
        self.pre_keys.remove(&id);
        self.written.remove(&id);
        self.removed.insert(id);
        Ok(())
    }
}

pub(crate) struct SignedPreKeyPart {
    signed_pre_keys: BTreeMap<SignedPreKeyId, SignedPreKeyRecord>,
    written: BTreeSet<SignedPreKeyId>,
}

#[async_trait(?Send)]
impl SignedPreKeyStore for SignedPreKeyPart {
    async fn get_signed_pre_key(&self, id: SignedPreKeyId) -> Result<SignedPreKeyRecord> {
        self.signed_pre_keys
            .get(&id)
            .cloned()
            .ok_or(SignalProtocolError::InvalidSignedPreKeyId)
    }

    async fn save_signed_pre_key(
        &mut self,
        id: SignedPreKeyId,
        record: &SignedPreKeyRecord,
    ) -> Result<()> {
        self.signed_pre_keys.insert(id, record.clone());
        self.written.insert(id);
        Ok(())
    }
}

pub(crate) struct KyberPreKeyPart {
    kyber_pre_keys: BTreeMap<KyberPreKeyId, KyberPreKeyRecord>,
    written: BTreeSet<KyberPreKeyId>,
    used: BTreeSet<KyberPreKeyId>,
}

#[async_trait(?Send)]
impl KyberPreKeyStore for KyberPreKeyPart {
    async fn get_kyber_pre_key(&self, id: KyberPreKeyId) -> Result<KyberPreKeyRecord> {
        self.kyber_pre_keys
            .get(&id)
            .cloned()
            .ok_or(SignalProtocolError::InvalidKyberPreKeyId)
    }

    async fn save_kyber_pre_key(
        &mut self,
        id: KyberPreKeyId,
        record: &KyberPreKeyRecord,
    ) -> Result<()> {
        self.kyber_pre_keys.insert(id, record.clone());
        self.written.insert(id);
        Ok(())
    }

    /// Reported back, not deleted: only Dart knows whether the id is a
    /// one-time key (delete) or the last-resort key (keep).
    async fn mark_kyber_pre_key_used(
        &mut self,
        id: KyberPreKeyId,
        _ec_prekey_id: SignedPreKeyId,
        _base_key: &PublicKey,
    ) -> Result<()> {
        self.used.insert(id);
        Ok(())
    }
}
