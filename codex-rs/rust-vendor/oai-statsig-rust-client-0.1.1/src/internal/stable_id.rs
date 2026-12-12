use std::path::PathBuf;
use std::sync::Arc;

use arc_swap::ArcSwapOption;

use crate::adapters::{StableIdAdapter, StableIdReadRequest, StableIdWriteRequest};
use crate::internal::error_observer::sdk_error_unassigned;
use crate::options::StatsigOptions;
use crate::user::StatsigUser;
use crate::user_internal::StatsigUserInternal;

pub(crate) struct StableIdResolver {
    adapter: Arc<StableIdAdapter>,
    root_cache_directory: Option<PathBuf>,
    options: Arc<StatsigOptions>,
    resolved: ArcSwapOption<Arc<str>>,
    sdk_key: Arc<str>,
}

impl StableIdResolver {
    pub(crate) fn new(
        sdk_key: &Arc<str>,
        adapter: Arc<StableIdAdapter>,
        root_cache_directory: Option<PathBuf>,
        options: Arc<StatsigOptions>,
    ) -> Self {
        Self {
            adapter,
            root_cache_directory,
            options,
            resolved: ArcSwapOption::const_empty(),
            sdk_key: Arc::clone(sdk_key),
        }
    }

    pub(crate) fn resolve(&self, user: &StatsigUserInternal) -> Arc<str> {
        if let Some(stable_id) = self.resolved.load_full() {
            if let Some(override_stable_id) = stable_id_override(user.inner())
                && override_stable_id != stable_id.as_ref().as_ref()
            {
                return self.store_and_persist_resolved(override_stable_id);
            }

            return Arc::clone(stable_id.as_ref());
        }

        if let Some(override_stable_id) = stable_id_override(user.inner()) {
            return self.store_and_persist_resolved(override_stable_id);
        }

        let stable_id = match self.load_persisted() {
            Some(stable_id) => stable_id,
            None => self.generate_and_persist(),
        };
        self.store_resolved(Arc::clone(&stable_id));
        stable_id
    }

    fn load_persisted(&self) -> Option<Arc<str>> {
        match self.adapter.load_stable_id(StableIdReadRequest {
            sdk_key: self.sdk_key.as_ref(),
            cache_root: self.root_cache_directory.as_deref(),
            options: self.options.as_ref(),
        }) {
            Ok(Some(stable_id)) => Some(stable_id),
            Ok(None) => None,
            Err(error) => {
                sdk_error_unassigned!(
                    statsig_error = error;
                    "failed to load persisted Statsig StableID"
                );
                None
            }
        }
    }

    fn generate_and_persist(&self) -> Arc<str> {
        let stable_id = Arc::<str>::from(uuid::Uuid::new_v4().to_string());
        self.persist_resolved(stable_id.as_ref());
        stable_id
    }

    fn store_and_persist_resolved(&self, stable_id: &str) -> Arc<str> {
        let stable_id = Arc::<str>::from(stable_id);
        self.store_resolved(Arc::clone(&stable_id));
        self.persist_resolved(stable_id.as_ref());
        stable_id
    }

    fn persist_resolved(&self, stable_id: &str) {
        if let Err(error) = self.adapter.write_stable_id(StableIdWriteRequest {
            sdk_key: self.sdk_key.as_ref(),
            cache_root: self.root_cache_directory.as_deref(),
            stable_id,
            options: self.options.as_ref(),
        }) {
            sdk_error_unassigned!(
                statsig_error = error;
                "failed to persist Statsig StableID"
            );
        }
    }

    fn store_resolved(&self, stable_id: Arc<str>) {
        if self
            .resolved
            .load_full()
            .as_deref()
            .is_some_and(|resolved| resolved.as_ref() == stable_id.as_ref())
        {
            return;
        }

        self.resolved.store(Some(Arc::new(stable_id)));
    }
}

fn stable_id_override(user: &StatsigUser) -> Option<&str> {
    user.custom_ids
        .as_ref()
        .and_then(|custom_ids| custom_ids.get("stableID"))
        .map(String::as_str)
}

#[cfg(test)]
impl StableIdResolver {
    pub(crate) fn shares_resolved_with(&self, stable_id: &Arc<str>) -> bool {
        self.resolved
            .load_full()
            .is_some_and(|resolved| Arc::ptr_eq(resolved.as_ref(), stable_id))
    }
}
