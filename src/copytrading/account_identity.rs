//! Bind authenticated venue credentials to the ledger account before work starts.
use crate::copytrading::persistent::PersistentError;
use sqlx::SqlitePool;

// Keep the existing startup/operator call sites and their ordering. The method
// belongs to the application layer because it reads the account ledger.
impl crate::venue::intl_clob_exec::IntlClobCopyAdapter {
    /// Bind the actual authenticated client to the ledger before venue work.
    pub async fn verify_account_identity(
        &self,
        pool: &SqlitePool,
        account_id: i64,
    ) -> Result<(), PersistentError> {
        let identity = self
            .authenticated_identity()
            .map_err(|message| PersistentError::Config(message.into()))?;
        verify_account_identity(
            pool,
            account_id,
            &identity.signer,
            identity.funder.as_deref(),
            identity.signature_type,
        )
        .await
    }
}

pub async fn verify_account_identity(
    pool: &SqlitePool,
    account_id: i64,
    signer: &str,
    funder: Option<&str>,
    signature_type: &str,
) -> Result<(), PersistentError> {
    let row: Option<(String, Option<String>, String)> = sqlx::query_as(
        "SELECT signing_address, funder_address, signature_type FROM accounts WHERE id = ?",
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| PersistentError::Database(error.to_string()))?;
    let matches = row.is_some_and(|(stored_signer, stored_funder, stored_type)| {
        stored_signer.eq_ignore_ascii_case(signer)
            && stored_funder.as_deref().map(str::to_ascii_lowercase)
                == funder.map(str::to_ascii_lowercase)
            && stored_type == signature_type
    });
    if !matches {
        return Err(PersistentError::Config("authenticated wallet identity does not match ledger account; execution and recovery refused".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn credential_wallet_must_match_all_database_identity_fields() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::query("CREATE TABLE accounts (id INTEGER, signing_address TEXT, funder_address TEXT, signature_type TEXT)")
            .execute(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO accounts VALUES (1, 'synthetic-signer', 'synthetic-funder', 'proxy')",
        )
        .execute(&pool)
        .await
        .unwrap();
        for (account, signer, funder, kind) in [
            (1, "wrong-signer", Some("synthetic-funder"), "proxy"),
            (1, "synthetic-signer", Some("wrong-funder"), "proxy"),
            (1, "synthetic-signer", None, "proxy"),
            (1, "synthetic-signer", Some("synthetic-funder"), "eoa"),
            (2, "synthetic-signer", Some("synthetic-funder"), "proxy"),
        ] {
            assert!(
                verify_account_identity(&pool, account, signer, funder, kind)
                    .await
                    .is_err()
            );
        }
        verify_account_identity(
            &pool,
            1,
            "synthetic-signer",
            Some("synthetic-funder"),
            "proxy",
        )
        .await
        .unwrap();
        sqlx::query("UPDATE accounts SET funder_address = NULL, signature_type = 'eoa'")
            .execute(&pool)
            .await
            .unwrap();
        verify_account_identity(&pool, 1, "synthetic-signer", None, "eoa")
            .await
            .unwrap();
    }
}
