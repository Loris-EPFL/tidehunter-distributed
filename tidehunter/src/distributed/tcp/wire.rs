//! Wire protocol: version, transport handshake, requests and replies.

use super::*;

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) struct Receipt {
    pub(super) id: BatchId,
    pub(super) version: BatchVersion,
    pub(super) address: PhysicalValueAddress,
}

impl Receipt {
    pub(super) fn durable(self) -> DurableBatch {
        DurableBatch::from_validated_parts(self.id, self.version, self.address)
    }
}
