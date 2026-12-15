//! The hand-off between the unprivileged web panel and `ops_apply`
//! (OPS-11 W2): the web panel writes a draft and its metadata into its own
//! staging directory; `ops_apply apply-staged`, run as root through sudo,
//! reads them back as untrusted input and re-validates everything.

use serde::{Deserialize, Serialize};

/// The draft unified configuration (`trading-config.json` content).
pub const DRAFT_FILE: &str = "draft.json";
/// [`StagedMeta`] as JSON.
pub const META_FILE: &str = "draft.meta.json";
/// Refuse anything larger: a real configuration is a few kilobytes.
pub const MAX_DRAFT_BYTES: u64 = 256 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedMeta {
    /// The unified configuration exported from the database when the
    /// operator started editing. `ops_apply` refuses the draft when the
    /// database's current export differs (someone changed it meanwhile).
    pub base_export: String,
    /// Free text identifying who asked (for the audit record only).
    pub requested_by: String,
    pub created_at: String,
}

/// `ops_apply show-config` output: the two public (non-secret) files the
/// web panel cannot read itself, so it can refresh its copy after a change
/// without a restart. Printed as one `config<TAB><json>` line.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigMirror {
    pub public_env: String,
    pub trading_config: Option<String>,
}

/// The tag of the [`ConfigMirror`] line.
pub const CONFIG_LINE_TAG: &str = "config";
