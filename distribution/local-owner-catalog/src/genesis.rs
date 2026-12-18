// SPDX-License-Identifier: Apache-2.0
//! One immutable, local-only R3 founding promise per fenced identity.
//! This is not Raft voting or membership. No route or broker is enabled.
use super::{
    attestation::DirectWitness, err, private, Fence, IdentityLease, KeyPair, Stored, MAX_IDENTITY,
    STORE,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io;

pub(super) const STORED_VERSION: u32 = 2;
const ROSTER: &[u8] = b"nats-local-owner/genesis/roster/v1\0";
const PROMISE: &[u8] = b"nats-local-owner/genesis/promise/v1\0";

/// Untrusted wire statement. Only the exact local record can validate it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Promise {
    issuer: String,
    roster: String,
    signature: Vec<u8>,
}

impl Promise {
    pub fn issuer(&self) -> &str {
        &self.issuer
    }
    pub fn roster_id(&self) -> &str {
        &self.roster
    }
}

/// Opaque and not deserializable. This receipt does not imply a live quorum.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Certificate([Promise; 3]);
impl Certificate {
    pub fn promises(&self) -> &[Promise; 3] {
        &self.0
    }
    pub fn roster_id(&self) -> &str {
        self.0[0].roster_id()
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    // Private, sorted by listener. Never populated from received promises.
    pub(super) members: [Fence; 3],
    pub(super) certified: Option<[Promise; 3]>,
}

fn payload(id: &str, key: &str) -> Vec<u8> {
    // Fixed-width SHA-256 hex and canonical server NKey.
    [PROMISE, id.as_bytes(), key.as_bytes()].concat()
}

impl Record {
    fn id(&self, namespace: &str) -> io::Result<String> {
        let body = serde_json::to_vec(&(namespace, &self.members)).map_err(io::Error::other)?;
        Ok(format!(
            "{:x}",
            Sha256::new()
                .chain_update(ROSTER)
                .chain_update(body)
                .finalize()
        ))
    }
    pub(super) fn validate(&self, namespace: &str, local: &Fence) -> io::Result<()> {
        if !self.members.contains(local)
            || !self.members.iter().map(|m| m.listen).eq(local.scope.hull)
        {
            return Err(err("incomplete or foreign founding set"));
        }
        for (i, member) in self.members.iter().enumerate() {
            if !member.valid()
                || member.scope != local.scope
                || self.members[..i].iter().any(|m| m.conflicts(member))
            {
                return Err(err("inconsistent founding identities"));
            }
        }
        if let Some(promises) = &self.certified {
            let id = self.id(namespace)?;
            for (m, p) in self.members.iter().zip(promises) {
                if p.issuer != m.public_key
                    || p.roster != id
                    || p.signature.len() != 64
                    || !KeyPair::from_public_key(&m.public_key)
                        .is_ok_and(|k| k.verify(&payload(&id, &m.public_key), &p.signature).is_ok())
                {
                    return Err(err("invalid founding certificate"));
                }
            }
        }
        Ok(())
    }
}

impl IdentityLease {
    pub(super) fn genesis_document(&self) -> io::Result<(u32, Stored)> {
        let uid = rustix::process::getuid();
        if uid != rustix::process::geteuid() {
            return Err(err("owner changed"));
        }
        private::only_entry(&self._store, Some(STORE))?;
        let doc: Stored = private::read(&self._store, STORE, uid.as_raw(), MAX_IDENTITY)?;
        doc.verify(self.namespace(), &self.fence)?;
        Ok((uid.as_raw(), doc))
    }
    pub(super) fn genesis_guard(&self) -> io::Result<std::sync::MutexGuard<'_, ()>> {
        self.genesis_lock
            .lock()
            .map_err(|_| err("interrupted genesis operation"))
    }
    /// Both witnesses must be live, distinct direct outbound proofs for this exact lease.
    pub fn promise_genesis(&self, peers: [DirectWitness<'_>; 2]) -> io::Result<Promise> {
        self.promise_at_boundary(peers, || Ok(()))
    }
    fn promise_at_boundary(
        &self,
        peers: [DirectWitness<'_>; 2],
        after_sync: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<Promise> {
        let _guard = self.genesis_guard()?;
        let (uid, mut doc) = self.genesis_document()?;
        let mut members = [
            self.fence.clone(),
            peers[0].checked_peer(self)?.clone(),
            peers[1].checked_peer(self)?.clone(),
        ];
        members.sort_unstable_by_key(|m| m.listen);
        let candidate = Record {
            members,
            certified: None,
        };
        candidate.validate(self.namespace(), &self.fence)?;
        let id = candidate.id(self.namespace())?;
        if let Some(prior) = &doc.genesis {
            if prior.members != candidate.members {
                return Err(err("conflicting founding promise"));
            }
        } else {
            doc.version = STORED_VERSION;
            doc.genesis = Some(candidate);
            private::write(&self._store, STORE, uid, &doc, MAX_IDENTITY, true)?;
        }
        // Including retries after a rename whose directory sync failed. private::write
        // always fsyncs the file before rename. Nothing is signed before this barrier.
        self._store.sync_all()?;
        after_sync()?;
        for peer in &peers {
            peer.checked_peer(self)?;
        }
        let key = KeyPair::from_seed(&doc.seed).map_err(io::Error::other)?;
        let issuer = self.public_key().to_owned();
        let signature = key.sign(&payload(&id, &issuer)).map_err(io::Error::other)?;
        Ok(Promise {
            issuer,
            roster: id,
            signature,
        })
    }
    /// Must have promised independently first. Duplicates and foreign statements fail;
    /// arriving in another order never changes the resulting certificate.
    pub fn certify_genesis(&self, proofs: [Promise; 3]) -> io::Result<Certificate> {
        let _guard = self.genesis_guard()?;
        let (uid, mut doc) = self.genesis_document()?;
        self.certify_document(uid, &mut doc, proofs)
    }
    // Caller holds the genesis guard and has verified this document.
    fn certify_document(
        &self,
        uid: u32,
        doc: &mut Stored,
        mut proofs: [Promise; 3],
    ) -> io::Result<Certificate> {
        let record = doc
            .genesis
            .as_mut()
            .ok_or_else(|| err("no durable local promise"))?;
        proofs
            .sort_unstable_by_key(|p| record.members.iter().position(|m| m.public_key == p.issuer));
        if let Some(existing) = &record.certified {
            if existing != &proofs {
                return Err(err("conflicting founding certificate"));
            }
        } else {
            record.certified = Some(proofs.clone());
            record.validate(self.namespace(), &self.fence)?;
            private::write(&self._store, STORE, uid, doc, MAX_IDENTITY, true)?;
        }
        self._store.sync_all()?;
        Ok(Certificate(proofs))
    }
    /// Read a verified historic certificate without synthesizing membership.
    pub fn genesis_certificate(&self) -> io::Result<Option<Certificate>> {
        let _guard = self.genesis_guard()?;
        let (_, doc) = self.genesis_document()?;
        self._store.sync_all()?;
        Ok(doc.genesis.and_then(|r| r.certified).map(Certificate))
    }
}

mod membership;
pub use membership::{FoundingMember, MembershipEvidence};

#[cfg(test)]
mod tests;
