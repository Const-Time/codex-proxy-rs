//! A Cookie-only CAS can carry a confirmed catalog to the new revision.
//! The store is authoritative. Readers wait only if they observed the pending revision.

use super::*;
use gateway_core::account::{CredentialRevision, SessionDataRevision};
use tokio::sync::watch;

pub(super) struct CatalogPublication<'a> {
    cache: &'a RwLock<CatalogCacheState>,
    pub(super) revision: u64,
    pub(super) start: usize,
}

impl Drop for CatalogPublication<'_> {
    fn drop(&mut self) {
        let mut cache = self
            .cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.active_publications -= 1;
        if cache.active_publications == 0 {
            cache.cookie_moves.clear();
        }
    }
}

struct CookiePublication<'a> {
    catalog: &'a CodexCredentialCatalogService,
    old: CodexCatalogScope,
    next: CodexCatalogScope,
    _done: watch::Sender<()>,
    confirmed: bool,
}

impl CodexCredentialCatalogSnapshot {
    pub(super) fn transfer_cookies(&mut self, old: &CodexCatalogScope, next: &CodexCatalogScope) {
        if let Some(entry) = self.scope_catalogs.remove(old) {
            self.scope_catalogs.entry(next.clone()).or_insert(entry);
        }
    }
}

impl CodexCredentialCatalogService {
    // An in-flight refresh may have saved to Postgres just before a session CAS.
    // Record only confirmed moves until every such publication has ended.
    pub(super) fn cache_revision(
        &self,
    ) -> Result<CatalogPublication<'_>, CodexCredentialCatalogError> {
        let mut cache = self
            .cache
            .write()
            .map_err(|_| CodexCredentialCatalogError::Cache)?;
        cache.active_publications += 1;
        Ok(CatalogPublication {
            cache: &self.cache,
            revision: cache.revision,
            start: cache.cookie_moves.len(),
        })
    }

    pub(in crate::credential) async fn wait_for_cookies(
        &self,
        accounts: &[ProviderAccount],
    ) -> Result<(), CodexCredentialCatalogError> {
        let waits = {
            let cache = self
                .cache
                .read()
                .map_err(|_| CodexCredentialCatalogError::Cache)?;
            if cache.cookie_updates.is_empty() {
                return Ok(());
            }
            let mut waits = Vec::new();
            for account in accounts {
                if let Some(wait) = cache
                    .cookie_updates
                    .get(&CodexCatalogScope::for_account(account)?)
                {
                    waits.push(wait.clone());
                }
            }
            waits
        };
        for mut wait in waits {
            let _ = wait.changed().await;
        }
        Ok(())
    }

    pub(in crate::credential) async fn save_cookies(
        &self,
        account: &ProviderAccount,
        data: crate::credential::CodexCredentialData,
    ) -> Result<CredentialRevision, CredentialRepositoryError> {
        self.wait_for_cookies(std::slice::from_ref(account))
            .await
            .map_err(|_| CredentialRepositoryError::Store)?;
        let revision = account
            .revision()
            .next()
            .map_err(|_| CredentialRepositoryError::RevisionConflict)?;
        let old = CodexCatalogScope::for_account(account)
            .map_err(|_| CredentialRepositoryError::InvalidCredentialData)?;
        let next = CodexCatalogScope::at_revision(account, revision)
            .map_err(|_| CredentialRepositoryError::InvalidCredentialData)?;
        let (done, wait) = watch::channel(());
        {
            let mut cache = self
                .cache
                .write()
                .map_err(|_| CredentialRepositoryError::Store)?;
            let Entry::Vacant(slot) = cache.cookie_updates.entry(next.clone()) else {
                return Err(CredentialRepositoryError::RevisionConflict);
            };
            slot.insert(wait);
        }
        let guard = CookiePublication {
            catalog: self,
            old,
            next,
            _done: done,
            confirmed: false,
        };
        let outcome = self
            .repository
            .compare_and_swap_cookies(account, data)
            .await?;
        guard.committed(outcome, revision);
        Ok(outcome.revision)
    }
}

impl CookiePublication<'_> {
    fn committed(mut self, outcome: SessionDataRevision, expected: CredentialRevision) {
        if !outcome.same_plan || outcome.revision != expected {
            return;
        }
        self.confirmed = true;
        let mut cache = self
            .catalog
            .cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(snapshot) = cache.snapshot.as_mut() {
            snapshot.transfer_cookies(&self.old, &self.next);
        }
        if let Some(tag) = cache.pending_etags.remove(&self.old) {
            cache.pending_etags.entry(self.next.clone()).or_insert(tag);
        }
        if let Some(tag) = cache.inflight_etags.remove(&self.old) {
            cache.inflight_etags.entry(self.next.clone()).or_insert(tag);
        }
        if cache.active_publications > 0 {
            cache
                .cookie_moves
                .push((self.old.clone(), self.next.clone()));
        }
        let mut backoff = self
            .catalog
            .refresh_backoff
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(state) = backoff.remove(self.old.as_str()) {
            backoff
                .entry(self.next.as_str().to_owned())
                .or_insert(state);
        }
    }
}

impl Drop for CookiePublication<'_> {
    fn drop(&mut self) {
        self.catalog
            .cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .cookie_updates
            .remove(&self.next);
        if !self.confirmed {
            self.catalog.schedule_refresh();
        }
    }
}
