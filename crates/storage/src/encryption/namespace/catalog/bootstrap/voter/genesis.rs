use super::{
    CLOCK, CONTROL, Error, FORMAT_VERSION_KEY, GroupIndexSecret, INDEX_EPOCH, Inventory,
    NamespaceName, PROFILE, Record, RotationOperations, Scope, Timestamp, group,
};
use crate::{
    Key, Value, consensus_codec as raft, encryption::namespace::catalog::bootstrap::Controls,
};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;

/// Fixed-three identity fields from the cluster owner. Do not accept encoded
/// replica bytes, fingerprints, physical addresses or application records.
pub struct Placement<'a> {
    pub cluster: &'a str,
    pub group: &'a str,
    pub namespace: &'a NamespaceName,
    pub voters: [(u64, SocketAddr); 3],
}

/// Directory-free ciphertext only. No writer or reusable scope escapes.
pub struct Genesis {
    meta: [(Key, Value); 2],
    records: [(Key, Value); 4],
}

impl Placement<'_> {
    pub fn genesis(
        &self,
        local: u64,
        operations: &dyn RotationOperations,
        active: u64,
        index: &GroupIndexSecret,
    ) -> Result<Genesis, Error> {
        for name in [self.cluster, self.group] {
            if !(1..=256).contains(&name.len())
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            {
                return Err(Error::Address);
            }
        }
        for (i, &(id, endpoint)) in self.voters.iter().enumerate() {
            if id == 0
                || (i > 0 && id <= self.voters[i - 1].0)
                || endpoint.port() == 0
                || endpoint.ip().is_unspecified()
                || endpoint.ip().is_multicast()
                || matches!(endpoint, SocketAddr::V6(addr) if addr.flowinfo() != 0)
                || self.voters[..i].iter().any(|&(_, other)| other == endpoint)
            {
                return Err(Error::Address);
            }
        }
        if !self.voters.iter().any(|&(id, _)| id == local) {
            return Err(Error::Address);
        }
        let bytes = raft::group_bytes(
            self.cluster,
            self.group,
            self.namespace.as_str(),
            self.voters,
        );
        let fingerprint = raft::fingerprint(&bytes);
        let common = group(self.namespace, fingerprint)?;
        // Independently checked against cluster's scope_id during preflight.
        let id = Sha256::new()
            .chain_update(b"switchyard retained protected raft fixture v1\0")
            .chain_update(fingerprint)
            .chain_update(local.to_be_bytes())
            .finalize();
        let mut scope = Scope::new(self.namespace.as_str().into(), id.into())?;
        scope.profile = PROFILE;
        let root =
            raft::encode_root(&raft::replica_bytes(bytes, local)).map_err(|_| Error::Corrupt)?;
        let hard = raft::encode_hard_state(&Default::default()).map_err(|_| Error::Corrupt)?;
        let mut plan = Inventory::default().plan(&scope, operations, active)?;
        let controls = Controls::seal(
            &mut plan.writer,
            &scope,
            &common.0,
            Timestamp::UNIX_EPOCH,
            index,
        )?;
        let mut seal = |tag, value: &[u8]| {
            let key = raft::key(tag);
            let frame = plan.writer.seal(&scope, Record::Consensus, &key, value)?;
            Ok::<_, Error>((key, frame))
        };
        Ok(Genesis {
            meta: [
                (FORMAT_VERSION_KEY.to_vec(), PROFILE.to_be_bytes().to_vec()),
                (CONTROL.to_vec(), plan.control),
            ],
            records: [
                (CLOCK.to_vec(), controls.clock),
                seal(raft::ROOT, &root)?,
                seal(raft::HARD_STATE, &hard)?,
                (INDEX_EPOCH.to_vec(), controls.index),
            ],
        })
    }
}

impl Genesis {
    pub fn meta(&self) -> &[(Key, Value); 2] {
        &self.meta
    }

    pub fn records(&self) -> &[(Key, Value); 4] {
        &self.records
    }
}
