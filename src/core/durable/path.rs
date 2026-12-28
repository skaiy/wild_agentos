//! Claims-derived tenant durable database paths.
//!
//! The tenant directory is minted only from verified [`IsolationClaims`]. HTTP
//! input, engine history, [`super::DurableStart::claims_snapshot_digest`], and
//! configuration interpolation cannot supply it. The digest cannot reconstruct
//! tenant, project, or actor.

use std::path::{Path, PathBuf};

use super::DurableError;
use crate::isolation::IsolationClaims;

/// SQLite file name inside a claims-derived tenant directory.
pub const DURABLE_DB_FILE: &str = "durable.db";
/// Exclusive lock file that owns the tenant runtime for one process.
pub const DURABLE_LOCK_FILE: &str = "durable.lock";

/// Mint `<durable-root>/<tenant>/` from verified claims.
///
/// Isolation granularity matches L0: one directory per tenant. The tenant id
/// must already be lowercase so case-insensitive filesystems cannot collapse
/// two tenants onto one directory.
pub fn tenant_durable_dir(root: &Path, claims: &IsolationClaims) -> Result<PathBuf, DurableError> {
    let tenant = claims.tenant_id();
    if tenant.is_empty()
        || tenant == "."
        || tenant == ".."
        || tenant.bytes().any(|byte| byte.is_ascii_uppercase())
        || !tenant
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(DurableError::InvalidRequest {
            message: "durable tenant path requires a lowercase verified tenant id",
        });
    }
    let dir = root.join(tenant);
    if dir.parent() != Some(root) {
        return Err(DurableError::InvalidRequest {
            message: "durable tenant path escaped the configured root",
        });
    }
    Ok(dir)
}

/// Mint `<durable-root>/<tenant>/durable.db` from verified claims.
pub fn tenant_durable_db(root: &Path, claims: &IsolationClaims) -> Result<PathBuf, DurableError> {
    Ok(tenant_durable_dir(root, claims)?.join(DURABLE_DB_FILE))
}

/// Mint `<durable-root>/<tenant>/durable.lock` from verified claims.
pub fn tenant_durable_lock(root: &Path, claims: &IsolationClaims) -> Result<PathBuf, DurableError> {
    Ok(tenant_durable_dir(root, claims)?.join(DURABLE_LOCK_FILE))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::durable::claims_snapshot_digest;
    use crate::isolation::IsolationClaims;

    #[test]
    fn path_is_minted_from_verified_tenant_claims() {
        let claims = IsolationClaims::from_verified("acme", "research_1", "owner").unwrap();
        let root = Path::new("/var/lib/wao/durable");
        assert_eq!(
            tenant_durable_db(root, &claims).unwrap(),
            root.join("acme").join("durable.db")
        );
        let digest = claims_snapshot_digest(&claims);
        let rendered = tenant_durable_db(root, &claims)
            .unwrap()
            .to_string_lossy()
            .into_owned();
        assert!(!rendered.contains(digest.as_str()));
        assert!(!rendered.contains("research_1"));
        assert!(!rendered.contains("owner"));
    }

    #[test]
    fn uppercase_tenant_is_rejected_before_a_path_is_minted() {
        let claims = IsolationClaims::from_verified("Acme", "research_1", "owner").unwrap();
        let err = tenant_durable_dir(Path::new("/tmp/durable"), &claims).unwrap_err();
        assert!(matches!(err, DurableError::InvalidRequest { .. }));
    }
}
