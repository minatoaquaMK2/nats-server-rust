// SPDX-License-Identifier: Apache-2.0
//! A historic, owner-confirmed identity set; never a Raft or readiness capability.
use super::{Certificate, Promise, Stored};
use crate::{err, IdentityLease, LockedDir, OwnerCatalog, State};
use std::{
    io,
    net::{Ipv4Addr, SocketAddrV4},
};

/// Public fields only. An endpoint does not identify a member without its key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundingMember {
    name: String,
    listen: SocketAddrV4,
    server_id: String,
}
impl FoundingMember {
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn listen(&self) -> SocketAddrV4 {
        self.listen
    }
    pub fn server_id(&self) -> &str {
        &self.server_id
    }
}

/// A snapshot in ascending route-port order. Revalidate before each activation.
/// This says nothing about broker disk replay, availability, or committed votes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MembershipEvidence {
    members: [FoundingMember; 3],
    certificate: Certificate,
}
impl MembershipEvidence {
    pub fn members(&self) -> &[FoundingMember; 3] {
        &self.members
    }
    pub fn certificate(&self) -> &Certificate {
        &self.certificate
    }
}

impl OwnerCatalog {
    /// No catalog or store is provisioned or repaired. Ambiguous partial states fail.
    pub fn certified_members(
        &self,
        lease: &IdentityLease,
    ) -> io::Result<Option<MembershipEvidence>> {
        self.with_founding_record(lease, |_, doc| {
            let record = doc.genesis.ok_or_else(|| err("no durable local promise"))?;
            Ok(record.certified.map(|proofs| {
                let members = record.members.map(|m| FoundingMember {
                    name: m.name,
                    listen: SocketAddrV4::new(Ipv4Addr::LOCALHOST, m.listen),
                    server_id: m.public_key,
                });
                MembershipEvidence {
                    members,
                    certificate: Certificate(proofs),
                }
            }))
        })
    }

    pub(crate) fn promised_roster(&self, lease: &IdentityLease) -> io::Result<String> {
        self.with_founding_record(lease, |_, doc| {
            let record = doc.genesis.ok_or_else(|| err("no durable local promise"))?;
            Ok(Some(record.id(self.namespace())?))
        })?
        .ok_or_else(|| err("no durable local promise"))
    }

    pub(crate) fn install_recovery(
        &self,
        lease: &IdentityLease,
        proofs: [Promise; 3],
    ) -> io::Result<Certificate> {
        self.with_founding_record(lease, |uid, mut doc| {
            lease.certify_document(uid, &mut doc, proofs).map(Some)
        })?
        .ok_or_else(|| err("no durable local promise"))
    }

    fn with_founding_record<T>(
        &self,
        lease: &IdentityLease,
        action: impl FnOnce(u32, Stored) -> io::Result<Option<T>>,
    ) -> io::Result<Option<T>> {
        // Store lease is already held; catalog acquisition must be nonblocking.
        let root = LockedDir::exclusive(self.anchor.open()?)?;
        let state = State::load(&root, &self.anchor)?;
        if self.namespace() != state.namespace
            || lease.namespace() != state.namespace
            || !state.fences.contains(&lease.fence)
        {
            return Err(err("foreign or missing founding identity"));
        }
        let _guard = lease.genesis_guard()?;
        lease.store_anchor.open()?;
        let (uid, doc) = lease.genesis_document()?;
        let Some(record) = &doc.genesis else {
            return Ok(None);
        };
        if !state
            .fences
            .iter()
            .filter(|m| m.scope == lease.fence.scope)
            .eq(record.members.iter())
        {
            return Err(err("founding set does not match current owner catalog"));
        }
        lease._store.sync_all()?;
        root.sync_all()?;
        self.anchor.open()?;
        lease.store_anchor.open()?;
        action(uid, doc)
    }
}
