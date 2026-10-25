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

impl super::gtd_chain_evidence::Rpc {
    pub async fn prove_signal_group(&self,_tx:&str,_wallet:&str,_token:&str,_side:&str)->Result<SignalGroupProof,String> {
        Err("successful receipt verifier not implemented".into())
    }
}
#[cfg(test)]
#[path="signal_evidence_tests.rs"]
mod tests;
