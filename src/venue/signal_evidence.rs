//! Read-only successful-receipt evidence for existing Activity groups.
//! This is not finality, a balance proof, or authorization to execute pending.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SignalMember {
    pub exchange: String,
    pub log_index: i64,
    pub order_hash: String,
    pub shares: String,
    pub principal: String,
    pub fee: String,
}
/// Fields are private: only the RPC verifier can issue this capability.
#[derive(Debug, Clone)]
pub struct SignalGroupProof {
    pub(crate) tx_hash: String,
    pub(crate) wallet: String,
    pub(crate) token: String,
    pub(crate) side: String,
    pub(crate) block_hash: String,
    pub(crate) members: Vec<SignalMember>,
}
