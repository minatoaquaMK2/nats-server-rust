// SPDX-License-Identifier: Apache-2.0
//! A local signed roster authorizes exactly one pinned disk and route
//! assembly. No seed file, recovered address set or CLI flag is a voter.
use super::{
    build, durable, BasicNode, Bus, Client, ControlMember, ControlPins, KeyPair, PeerMap, Prepared,
    Result, Scope,
};
use nats_local_owner_catalog::broker::{Activation, Plan};
use nats_rust_jetstream::replica::{CatalogSubjects, Command, IngressReply};
use nats_rust_routes::ControlSigner;
use std::{collections::BTreeMap, fs::File, io, path::Path, sync::Arc};

#[cfg(test)]
mod tests;

struct SigningKey(Arc<Activation>);
impl ControlSigner for SigningKey {
    fn public_key(&self) -> String {
        self.0.public_key().into()
    }

    fn sign_control(&self, digest: &[u8; 32]) -> io::Result<Vec<u8>> {
        self.0.sign_control(digest)
    }
}

impl durable::Directory for Arc<Activation> {
    fn path(&self) -> io::Result<&Path> {
        self.as_ref().path()
    }

    fn file(&self) -> &File {
        self.directory()
    }

    fn replace(&self, parts: [&[u8]; 4]) -> io::Result<bool> {
        self.replace_image(parts)
    }

    fn check_fresh(&self) -> io::Result<()> {
        self.as_ref().check_fresh()
    }
}

fn local_group(roster: &str) -> String {
    format!("full-v1:local-v1:{roster}")
}

/// Check existing disk bytes even on -t. Opening the actual Raft store later
/// checks them again under its lifetime lock and replays the committed prefix.
pub fn inspect_local(plan: &Plan) -> io::Result<()> {
    if let Some((folder, roster, voter)) = plan.expected_image() {
        durable::Image::initialized(folder, voter, &local_group(roster))?;
    }
    Ok(())
}

/// Consume the authority once. Open and replay before starting any peer
/// traffic. Existing logs cannot be initialized again, even after a crash.
pub async fn open_local(
    activation: Activation,
) -> Result<(Prepared, ControlPins<dyn ControlSigner>)> {
    let activation = Arc::new(activation);
    let evidence = activation.evidence();
    let group = local_group(evidence.certificate().roster_id());
    let mut roster = evidence.members().each_ref();
    roster.sort_by_key(|m| m.name());
    let mut names = BTreeMap::new();
    let mut trusted = BTreeMap::new();
    let mut members = BTreeMap::new();
    let mut local = None;
    for (index, member) in roster.iter().enumerate() {
        let id = index as u64 + 1;
        if member.server_id() == activation.public_key() {
            local = Some(id);
        }
        names.insert(id, member.name().to_owned());
        trusted.insert(id, KeyPair::from_public_key(member.server_id())?);
        members.insert(id, BasicNode::new(member.listen().to_string()));
    }
    let local = local.ok_or("local voter absent from the certified roster")?;
    let map = PeerMap {
        local,
        group: group.clone(),
        trusted: Arc::new(trusted),
        // This profile has no laboratory RPC key or fallback transport.
        #[cfg(any(test, feature = "lab-rpc"))]
        own: Arc::new(KeyPair::from_public_key(activation.public_key())?),
        members: Arc::new(members),
        forward: true,
        routed: Some(Arc::new(Bus::default())),
        scope: Some(Arc::new(Scope {
            cluster: activation.cluster().into(),
            stream: None,
            names,
        })),
    };
    let pins: ControlPins<dyn ControlSigner> = ControlPins {
        own: Arc::new(SigningKey(activation.clone())),
        group: group.clone(),
        members: roster.map(|m| ControlMember {
            name: m.name().into(),
            listen: m.listen().into(),
            server_id: m.server_id().into(),
        }),
    };
    let fresh = activation.fresh();
    let log = tokio::task::spawn_blocking(move || {
        durable::Store::open_locked(activation, local, &group, fresh, || Ok(()))
    })
    .await??;
    Ok((build(map, log, fresh).await?, pins))
}

impl Client {
    /// A recent leader observation may outlive either follower. Check a
    /// fresh majority before even submitting a command. No write retries.
    pub async fn submit_local(&self, command: Command) -> IngressReply {
        // Span the fresh quorum check AND the one-shot submission. Never
        // re-enter admission from a forwarded or already admitted request.
        let Ok(_permit) = super::transport::handoff::admit(&self.node, &self.map).await else {
            return IngressReply::Unresolved;
        };
        // A metadata request includes its own fresh ReadIndex on the selected
        // leader. Keep the admission permit across the full round trip.
        if let Some(query) = super::transport::metadata::Query::from_command(&command) {
            return query.read(&self.node, &self.map).await;
        }
        if !self.confirm_quorum().await {
            return IngressReply::Unresolved;
        }
        self.submit_admitted(command).await
    }

    /// A read-only error classification hint, including the replayed catalog.
    pub async fn known_subjects(&self) -> tokio::sync::watch::Receiver<CatalogSubjects> {
        self.machine.0.lock().await.subjects.subscribe()
    }

    /// A transient readiness hint. The actual command still needs a commit.
    pub async fn confirm_quorum(&self) -> bool {
        super::transport::confirm_quorum(&self.node, &self.map).await
    }
}
