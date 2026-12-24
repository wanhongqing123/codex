use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use serde::ser::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::StatsigEvent;
use crate::adapters::CompressionConfig;
use crate::error::StatsigError;
use crate::internal::cache_encoding::{
    CacheDecodeResult, decode_cache_bytes, decode_cache_bytes_with_limit, encode_cache_bytes,
};
use crate::internal::disk_cache::{DiskCacheRead, DiskCacheStore};
#[cfg(test)]
use crate::internal::error_observer::sdk_error_unassigned;
use crate::internal::hashing::djb2;
use crate::options::StatsigEnvironment;
use crate::user::StatsigUser;

pub(crate) const FAILED_EVENT_CACHE_NAMESPACE: &str = "event";
pub(crate) const EVALUATION_CACHE_NAMESPACE: &str = "evaluation";
pub(crate) const DEFAULT_UNDELIVERED_EVENT_CACHE_MAX_EVENTS: usize = 1000;
pub(crate) const DEFAULT_UNDELIVERED_EVENT_CACHE_MAX_ENCODED_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const DEFAULT_UNDELIVERED_EVENT_CACHE_MAX_DECODED_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const DEFAULT_USER_CACHE_MAX_ENTRIES: usize = 10;

const FAILED_EVENT_CACHE_KEY: &str = "failed";
const EVALUATION_CACHE_MANIFEST_NAMESPACE: &str = "metadata";
const EVALUATION_CACHE_MANIFEST_KEY: &str = "evals_manifest";

#[derive(Clone, Copy, Debug)]
pub(crate) struct FailedEventCacheReadLimits {
    pub(crate) max_encoded_bytes: usize,
    pub(crate) max_decoded_bytes: usize,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CachedUserCacheEntry {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "optional_utf8_bytes"
    )]
    evaluations: Option<Bytes>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    evaluation_identity_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    origin_source: Option<String>,
    #[serde(default, rename = "stableID", skip_serializing_if = "Option::is_none")]
    stable_id: Option<String>,
}

impl CachedUserCacheEntry {
    #[cfg(test)]
    pub(crate) fn evaluations(&self) -> Option<&str> {
        self.evaluations
            .as_deref()
            .and_then(|evaluations| std::str::from_utf8(evaluations).ok())
    }

    pub(crate) fn evaluation_bytes(&self) -> Option<&Bytes> {
        self.evaluations.as_ref()
    }

    pub(crate) fn set_evaluations(&mut self, evaluations: Bytes) {
        self.evaluations = Some(evaluations);
    }

    pub(crate) fn evaluation_identity_hash(&self) -> Option<&str> {
        self.evaluation_identity_hash.as_deref()
    }

    pub(crate) fn set_evaluation_identity_hash(&mut self, hash: Option<&str>) {
        self.evaluation_identity_hash = hash.map(str::to_string);
    }

    pub(crate) fn origin_source(&self) -> Option<&str> {
        self.origin_source.as_deref()
    }

    pub(crate) fn set_origin_source(&mut self, source: &str) {
        self.origin_source = Some(source.to_string());
    }

    pub(crate) fn stable_id(&self) -> Option<&str> {
        self.stable_id.as_deref()
    }

    pub(crate) fn set_stable_id(&mut self, stable_id: Option<&str>) {
        self.stable_id = stable_id.map(str::to_string);
    }
}

mod optional_utf8_bytes {
    use super::*;

    pub(super) fn serialize<S>(bytes: &Option<Bytes>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let evaluations = bytes
            .as_deref()
            .map(std::str::from_utf8)
            .transpose()
            .map_err(S::Error::custom)?;
        evaluations.serialize(serializer)
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<Option<Bytes>, D::Error>
    where
        D: Deserializer<'de>,
    {
        Option::<String>::deserialize(deserializer).map(|evaluations| evaluations.map(Bytes::from))
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct CachedFailedEventEntry {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    failed_events: Vec<StatsigEvent>,
}

impl CachedFailedEventEntry {
    fn extend_failed_events(&mut self, events: Vec<StatsigEvent>, max_events: usize) {
        self.failed_events.extend(events);
        self.trim_to_max_events(max_events);
    }

    fn take_failed_events(&mut self, max_events: usize) -> Vec<StatsigEvent> {
        self.trim_to_max_events(max_events);
        std::mem::take(&mut self.failed_events)
    }

    fn trim_to_max_events(&mut self, max_events: usize) {
        let failed_event_count = self.failed_events.len();
        if failed_event_count <= max_events {
            return;
        }

        let dropped_event_count = failed_event_count - max_events;
        self.failed_events.drain(..dropped_event_count);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CacheWriteStatus {
    Wrote,
    Unchanged,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct UserCacheManifest {
    #[serde(default)]
    entries: Vec<UserCacheManifestEntry>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct UserCacheManifestEntry {
    cache_key: String,
    last_updated: u64,
}

pub(crate) fn default_evaluations_cache_key_with_environment(
    sdk_key: &str,
    user: &StatsigUser,
    environment: Option<&StatsigEnvironment>,
) -> String {
    let user_id = user.user_id.as_deref().unwrap_or_default();
    let sorted_custom_ids = sorted_custom_ids(user).join(",");
    let mut key = format!("{sdk_key}:{user_id}:{sorted_custom_ids}");

    if let Some(environment) = environment {
        key.push_str(":env:");
        key.push_str(&sorted_environment(environment).join(","));
    }

    djb2(&key)
}

pub(crate) fn sdk_key_cache_hash(sdk_key: &str) -> String {
    djb2(sdk_key)
}

pub(crate) fn evaluations_manifest_cache_key(
    sdk_key: &str,
    environment: Option<&StatsigEnvironment>,
) -> String {
    let mut manifest_key = sdk_key.to_string();
    if let Some(environment) = environment {
        manifest_key.push_str(":env:");
        manifest_key.push_str(&sorted_environment(environment).join(","));
    }

    let manifest_hash = djb2(&manifest_key);
    format!("{EVALUATION_CACHE_MANIFEST_KEY}_{manifest_hash}")
}

pub(crate) fn failed_event_cache_key(sdk_key: &str) -> String {
    format!("{FAILED_EVENT_CACHE_KEY}_{}", sdk_key_cache_hash(sdk_key))
}

pub(crate) fn read_user_cache_entry(
    cache_store: &DiskCacheStore,
    cache_key: &str,
) -> Result<Option<CachedUserCacheEntry>, StatsigError> {
    let bytes = match cache_store.read(EVALUATION_CACHE_NAMESPACE, cache_key)? {
        Some(bytes) => bytes,
        None => return Ok(None),
    };
    let bytes = decode_cache_bytes(EVALUATION_CACHE_NAMESPACE, cache_key, bytes)?;

    match serde_json::from_slice(&bytes) {
        Ok(entry) => Ok(Some(entry)),
        Err(error) => {
            tracing::debug!("clearing malformed Statsig evaluation cache entry before read");
            clear_cache_entry(cache_store, EVALUATION_CACHE_NAMESPACE, cache_key);
            Err(StatsigError::from(error))
        }
    }
}

pub(crate) fn write_user_cache_entry(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
    environment: Option<&StatsigEnvironment>,
    cache_key: &str,
    entry: &CachedUserCacheEntry,
    compression: CompressionConfig,
    max_entries: usize,
) -> Result<CacheWriteStatus, StatsigError> {
    let bytes = serde_json::to_vec(entry)?;
    let encoded_bytes =
        encode_cache_bytes(EVALUATION_CACHE_NAMESPACE, cache_key, &bytes, compression)?;

    let manifest_cache_key = evaluations_manifest_cache_key(sdk_key, environment);
    let mut manifest = read_user_cache_manifest(cache_store, &manifest_cache_key)?;
    let existing_bytes = cache_store.read(EVALUATION_CACHE_NAMESPACE, cache_key)?;
    if manifest.contains(cache_key) && existing_bytes.as_deref() == Some(encoded_bytes.as_slice()) {
        return Ok(CacheWriteStatus::Unchanged);
    }

    evict_entries_for_cache_write(cache_store, &mut manifest, cache_key, max_entries)?;
    manifest.upsert(cache_key, current_time_ms());

    cache_store.write_atomic(EVALUATION_CACHE_NAMESPACE, cache_key, &encoded_bytes)?;

    write_user_cache_manifest(cache_store, &manifest_cache_key, &manifest)?;
    Ok(CacheWriteStatus::Wrote)
}

pub(crate) fn append_undelivered_events_to_cache(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
    events: Vec<StatsigEvent>,
    compression: CompressionConfig,
    max_events: usize,
) -> Result<usize, StatsigError> {
    append_undelivered_events_to_cache_impl(
        cache_store,
        sdk_key,
        events,
        compression,
        max_events,
        default_failed_event_cache_read_limits(),
    )
}

pub(crate) fn read_cached_undelivered_events(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
    max_events: usize,
) -> Result<Vec<StatsigEvent>, StatsigError> {
    read_cached_undelivered_events_impl(
        cache_store,
        sdk_key,
        max_events,
        default_failed_event_cache_read_limits(),
    )
}

pub(crate) fn clear_cached_undelivered_events(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
) -> Result<(), StatsigError> {
    delete_undelivered_event_cache_entry(cache_store, sdk_key)
}

fn append_undelivered_events_to_cache_impl(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
    events: Vec<StatsigEvent>,
    compression: CompressionConfig,
    max_events: usize,
    read_limits: FailedEventCacheReadLimits,
) -> Result<usize, StatsigError> {
    let event_count = events.len();
    let mut cache_entry =
        match read_undelivered_event_cache_entry(cache_store, sdk_key, read_limits) {
            Ok(Some(cache_entry)) => cache_entry,
            Ok(None) => CachedFailedEventEntry::default(),
            Err(StatsigError::Json(error)) => {
                tracing::debug!(
                    error = %error,
                    "ignoring malformed Statsig failed-event cache entry before append"
                );
                CachedFailedEventEntry::default()
            }
            Err(error) => return Err(error),
        };
    cache_entry.extend_failed_events(events, max_events);
    write_undelivered_event_cache_entry(cache_store, sdk_key, &cache_entry, compression)?;

    Ok(event_count)
}

fn read_cached_undelivered_events_impl(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
    max_events: usize,
    read_limits: FailedEventCacheReadLimits,
) -> Result<Vec<StatsigEvent>, StatsigError> {
    let mut cache_entry =
        match read_undelivered_event_cache_entry(cache_store, sdk_key, read_limits)? {
            Some(cache_entry) => cache_entry,
            None => return Ok(Vec::new()),
        };

    Ok(cache_entry.take_failed_events(max_events))
}

impl UserCacheManifest {
    fn contains(&self, cache_key: &str) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.cache_key == cache_key)
    }

    fn remove_oldest(&mut self) -> Option<UserCacheManifestEntry> {
        let oldest_index = self
            .entries
            .iter()
            .enumerate()
            .min_by_key(|(_, entry)| entry.last_updated)
            .map(|(index, _)| index)?;

        Some(self.entries.remove(oldest_index))
    }

    fn upsert(&mut self, cache_key: &str, last_updated: u64) {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.cache_key == cache_key)
        {
            entry.last_updated = last_updated;
            return;
        }

        self.entries.push(UserCacheManifestEntry {
            cache_key: cache_key.to_string(),
            last_updated,
        });
    }
}

fn sorted_custom_ids(user: &StatsigUser) -> Vec<String> {
    let mut custom_ids = user
        .custom_ids
        .as_ref()
        .map(|custom_ids| custom_ids.iter().collect::<Vec<_>>())
        .unwrap_or_default();

    custom_ids.sort_by_key(|(key, _)| *key);
    custom_ids
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect()
}

fn sorted_environment(environment: &StatsigEnvironment) -> Vec<String> {
    let mut entries = environment.iter().collect::<Vec<_>>();
    entries.sort_by_key(|(key, _)| *key);
    entries
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect()
}

fn evict_entries_for_cache_write(
    cache_store: &DiskCacheStore,
    manifest: &mut UserCacheManifest,
    cache_key: &str,
    max_entries: usize,
) -> Result<(), StatsigError> {
    if manifest.contains(cache_key) {
        return Ok(());
    }

    while manifest.entries.len() >= max_entries {
        let evicted_entry = match manifest.remove_oldest() {
            Some(entry) => entry,
            None => return Ok(()),
        };
        cache_store.delete(EVALUATION_CACHE_NAMESPACE, &evicted_entry.cache_key)?;
    }

    Ok(())
}

fn delete_undelivered_event_cache_entry(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
) -> Result<(), StatsigError> {
    let cache_key = failed_event_cache_key(sdk_key);
    cache_store.delete(FAILED_EVENT_CACHE_NAMESPACE, &cache_key)
}

fn read_user_cache_manifest(
    cache_store: &DiskCacheStore,
    manifest_cache_key: &str,
) -> Result<UserCacheManifest, StatsigError> {
    let bytes = match cache_store.read(EVALUATION_CACHE_MANIFEST_NAMESPACE, manifest_cache_key)? {
        Some(bytes) => bytes,
        None => return Ok(UserCacheManifest::default()),
    };

    serde_json::from_slice(&bytes).map_err(StatsigError::from)
}

fn read_undelivered_event_cache_entry(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
    read_limits: FailedEventCacheReadLimits,
) -> Result<Option<CachedFailedEventEntry>, StatsigError> {
    let cache_key = failed_event_cache_key(sdk_key);
    let bytes = match cache_store.read_with_limit(
        FAILED_EVENT_CACHE_NAMESPACE,
        &cache_key,
        read_limits.max_encoded_bytes,
    )? {
        DiskCacheRead::Bytes(bytes) => bytes,
        DiskCacheRead::Missing => return Ok(None),
        DiskCacheRead::TooLarge {
            byte_len,
            max_bytes,
        } => {
            tracing::debug!(
                byte_len,
                max_bytes,
                "clearing oversized Statsig failed-event cache entry before read"
            );
            delete_undelivered_event_cache_entry(cache_store, sdk_key)?;
            return Ok(None);
        }
    };
    let bytes = match decode_cache_bytes_with_limit(
        FAILED_EVENT_CACHE_NAMESPACE,
        &cache_key,
        bytes,
        read_limits.max_decoded_bytes,
    )? {
        CacheDecodeResult::Bytes(bytes) => bytes,
        CacheDecodeResult::TooLarge => {
            tracing::debug!(
                max_bytes = read_limits.max_decoded_bytes,
                "clearing oversized decoded Statsig failed-event cache entry before read"
            );
            delete_undelivered_event_cache_entry(cache_store, sdk_key)?;
            return Ok(None);
        }
    };

    match serde_json::from_slice(&bytes) {
        Ok(entry) => Ok(Some(entry)),
        Err(error) => {
            tracing::debug!("clearing malformed Statsig failed-event cache entry before read");
            delete_undelivered_event_cache_entry(cache_store, sdk_key)?;
            Err(StatsigError::from(error))
        }
    }
}

fn write_user_cache_manifest(
    cache_store: &DiskCacheStore,
    manifest_cache_key: &str,
    manifest: &UserCacheManifest,
) -> Result<(), StatsigError> {
    let bytes = serde_json::to_vec(manifest)?;
    cache_store.write_atomic(
        EVALUATION_CACHE_MANIFEST_NAMESPACE,
        manifest_cache_key,
        &bytes,
    )
}

fn write_undelivered_event_cache_entry(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
    entry: &CachedFailedEventEntry,
    compression: CompressionConfig,
) -> Result<(), StatsigError> {
    let cache_key = failed_event_cache_key(sdk_key);
    let bytes = serde_json::to_vec(entry)?;
    let encoded_bytes = encode_cache_bytes(
        FAILED_EVENT_CACHE_NAMESPACE,
        &cache_key,
        &bytes,
        compression,
    )?;
    cache_store.write_atomic(FAILED_EVENT_CACHE_NAMESPACE, &cache_key, &encoded_bytes)
}

fn current_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

fn default_failed_event_cache_read_limits() -> FailedEventCacheReadLimits {
    FailedEventCacheReadLimits {
        max_encoded_bytes: DEFAULT_UNDELIVERED_EVENT_CACHE_MAX_ENCODED_BYTES,
        max_decoded_bytes: DEFAULT_UNDELIVERED_EVENT_CACHE_MAX_DECODED_BYTES,
    }
}

fn clear_cache_entry(cache_store: &DiskCacheStore, namespace: &str, cache_key: &str) {
    if let Err(error) = cache_store.delete(namespace, cache_key) {
        tracing::debug!(
            statsig_error = %error,
            namespace,
            cache_key,
            "failed to clear malformed Statsig cache entry"
        );
    }
}

#[cfg(test)]
pub(crate) fn default_evaluations_cache_key(sdk_key: &str, user: &StatsigUser) -> String {
    default_evaluations_cache_key_with_environment(sdk_key, user, None)
}

#[cfg(test)]
pub(crate) fn drain_cached_undelivered_events(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
    max_events: usize,
) -> Vec<StatsigEvent> {
    let events = match read_cached_undelivered_events(cache_store, sdk_key, max_events) {
        Ok(events) => events,
        Err(error) => {
            sdk_error_unassigned!(
                statsig_error = error;
                "failed to read cached Statsig failed events"
            );
            return Vec::new();
        }
    };
    if events.is_empty() {
        return Vec::new();
    }

    match clear_cached_undelivered_events(cache_store, sdk_key) {
        Ok(()) => events,
        Err(error) => {
            sdk_error_unassigned!(
                statsig_error = error;
                "failed to clear cached Statsig failed events"
            );
            Vec::new()
        }
    }
}

#[cfg(test)]
pub(crate) fn append_undelivered_events_to_cache_with_read_limits(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
    events: Vec<StatsigEvent>,
    compression: CompressionConfig,
    max_events: usize,
    read_limits: FailedEventCacheReadLimits,
) -> Result<usize, StatsigError> {
    append_undelivered_events_to_cache_impl(
        cache_store,
        sdk_key,
        events,
        compression,
        max_events,
        read_limits,
    )
}

#[cfg(test)]
pub(crate) fn read_cached_undelivered_events_with_read_limits(
    cache_store: &DiskCacheStore,
    sdk_key: &str,
    max_events: usize,
    read_limits: FailedEventCacheReadLimits,
) -> Result<Vec<StatsigEvent>, StatsigError> {
    read_cached_undelivered_events_impl(cache_store, sdk_key, max_events, read_limits)
}
