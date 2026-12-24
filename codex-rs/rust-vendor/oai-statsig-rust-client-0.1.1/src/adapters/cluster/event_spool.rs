use std::collections::VecDeque;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tracing::debug;
use uuid::Uuid;

use crate::adapters::{EventBacklogWriteRequest, EventDeliveryRequest};
use crate::error::StatsigError;
use crate::internal::cache::sdk_key_cache_hash;
use crate::internal::time::{current_unix_second, timestamp_for_unix_second};
use crate::{StatsigEvent, StatsigOptions};

const CLUSTER_EVENT_SPOOL_DIRECTORY: &str = "event";
const PENDING_SPOOL_DIRECTORY: &str = "pending";
const CLAIMED_SPOOL_DIRECTORY: &str = "claimed";
const SPOOL_FILE_PREFIX: &str = "evt_";
const SPOOL_FILE_EXTENSION: &str = "json";
const SPOOL_TIMESTAMP_LEN: usize = 15;
const SPOOL_ENTRY_VERSION: u32 = 1;
pub(super) const CLUSTER_EVENT_SPOOL_CLAIM_PAGE_SIZE: usize = 20;

const CLUSTER_EVENT_SPOOL_MAX_PENDING_BYTES: u64 = 50 * 1024 * 1024;

#[derive(Clone, Debug)]
pub(super) struct ClusterEventSpool {
    root: PathBuf,
    file_identity: Arc<ClusterEventSpoolFileIdentity>,
}

#[derive(Debug)]
struct ClusterEventSpoolFileIdentity {
    process_id: u32,
    nonce: String,
    next_sequence: AtomicU64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ClusterEventSpoolEntry {
    version: u32,
    pub(super) sdk_key: String,
    #[serde(rename = "stableID")]
    pub(super) stable_id: String,
    source_flush_type: String,
    created_at: u64,
    pub(super) events: Vec<StatsigEvent>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ClusterEventSpoolWriteEntry<'a> {
    version: u32,
    sdk_key: &'a str,
    #[serde(rename = "stableID")]
    stable_id: &'a str,
    source_flush_type: &'a str,
    created_at: u64,
    events: &'a [StatsigEvent],
}

#[derive(Debug)]
pub(super) struct ClaimedClusterEventBatch {
    path: PathBuf,
    pending_path: PathBuf,
    pub(super) entry: ClusterEventSpoolEntry,
}

#[derive(Clone, Copy, Debug)]
struct ClusterEventSpoolRetentionLimits {
    max_pending_files: usize,
    max_pending_bytes: u64,
}

#[derive(Debug)]
struct PendingSpoolFile {
    path: PathBuf,
    byte_count: u64,
}

impl ClusterEventSpool {
    pub(super) fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            root: directory.into().join(CLUSTER_EVENT_SPOOL_DIRECTORY),
            file_identity: Arc::new(ClusterEventSpoolFileIdentity::new()),
        }
    }

    pub(super) fn write_batch(
        &self,
        request: EventDeliveryRequest<'_>,
    ) -> Result<(), StatsigError> {
        self.write_batch_impl(
            request.sdk_key,
            request.stable_id,
            request.flush_type,
            request.events,
            request.options.disable_all_caching,
            retention_limits_for_options(request.options),
        )
    }

    pub(super) fn write_backlog_batch(
        &self,
        request: EventBacklogWriteRequest<'_>,
    ) -> Result<(), StatsigError> {
        self.write_batch_impl(
            request.sdk_key,
            request.stable_id,
            request.flush_type,
            request.events,
            request.options.disable_all_caching,
            retention_limits_for_options(request.options),
        )
    }

    pub(super) fn recover_claimed_batches(
        &self,
        options: &StatsigOptions,
    ) -> Result<(), StatsigError> {
        for path in sorted_files(&self.claimed_dir())? {
            let Some(file_name) = path.file_name() else {
                continue;
            };
            let pending_path = self.pending_dir().join(file_name);
            fs::create_dir_all(self.pending_dir()).map_err(|error| {
                StatsigError::Cache(format!(
                    "failed to create cluster event spool directory {}: {error}",
                    self.pending_dir().display()
                ))
            })?;
            rename_file(&path, &pending_path, "recover cluster event spool batch")?;
        }

        self.enforce_pending_retention(retention_limits_for_options(options))?;
        Ok(())
    }

    pub(super) fn claim_pending_batches(
        &self,
        options: &StatsigOptions,
    ) -> Result<Vec<ClaimedClusterEventBatch>, StatsigError> {
        self.claim_pending_batches_with_limit(
            CLUSTER_EVENT_SPOOL_CLAIM_PAGE_SIZE,
            retention_limits_for_options(options),
        )
    }

    fn write_batch_impl(
        &self,
        sdk_key: &str,
        stable_id: &str,
        flush_type: &str,
        events: &[StatsigEvent],
        cache_disabled: bool,
        retention_limits: ClusterEventSpoolRetentionLimits,
    ) -> Result<(), StatsigError> {
        if events.is_empty() {
            return Ok(());
        }
        if cache_disabled {
            return Err(StatsigError::Cache(
                "cluster event spool is disabled by event logging cache options".to_string(),
            ));
        }

        let entry = ClusterEventSpoolWriteEntry {
            version: SPOOL_ENTRY_VERSION,
            sdk_key,
            stable_id,
            source_flush_type: flush_type,
            created_at: current_time_ms(),
            events,
        };
        let bytes = serde_json::to_vec(&entry)?;
        let pending_dir = self.pending_dir();
        fs::create_dir_all(&pending_dir).map_err(|error| {
            StatsigError::Cache(format!(
                "failed to create cluster event spool directory {}: {error}",
                pending_dir.display()
            ))
        })?;

        let temp_path = write_temp_file(&pending_dir, &bytes)?;
        let sdk_key_hash = sdk_key_cache_hash(sdk_key);
        let target_path = match self.publish_pending_temp_file(&temp_path, &sdk_key_hash) {
            Ok(path) => path,
            Err(error) => {
                let _ = fs::remove_file(&temp_path);
                return Err(error);
            }
        };
        let _ = fs::remove_file(&temp_path);
        self.enforce_pending_retention(retention_limits)?;
        debug!(
            path = %target_path.display(),
            event_count = events.len(),
            "wrote Statsig cluster event spool batch"
        );
        Ok(())
    }

    fn claim_pending_batches_with_limit(
        &self,
        max_batches: usize,
        retention_limits: ClusterEventSpoolRetentionLimits,
    ) -> Result<Vec<ClaimedClusterEventBatch>, StatsigError> {
        if max_batches == 0 {
            return Ok(Vec::new());
        }

        self.enforce_pending_retention(retention_limits)?;
        let mut claimed = Vec::new();
        for pending_path in sorted_files(&self.pending_dir())?
            .into_iter()
            .take(max_batches)
        {
            let file_name = match pending_path.file_name() {
                Some(file_name) => file_name,
                None => continue,
            };
            fs::create_dir_all(self.claimed_dir()).map_err(|error| {
                StatsigError::Cache(format!(
                    "failed to create cluster event claimed directory {}: {error}",
                    self.claimed_dir().display()
                ))
            })?;
            let claimed_path = self.claimed_dir().join(file_name);
            match fs::rename(&pending_path, &claimed_path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(StatsigError::Cache(format!(
                        "failed to claim cluster event spool file {}: {error}",
                        pending_path.display()
                    )));
                }
            }

            let bytes = fs::read(&claimed_path).map_err(|error| {
                StatsigError::Cache(format!(
                    "failed to read claimed cluster event spool file {}: {error}",
                    claimed_path.display()
                ))
            })?;
            let entry = match serde_json::from_slice::<ClusterEventSpoolEntry>(&bytes) {
                Ok(entry) => entry,
                Err(error) => {
                    discard_invalid_spool_file(&claimed_path, error.to_string())?;
                    continue;
                }
            };
            if entry.version != SPOOL_ENTRY_VERSION {
                discard_invalid_spool_file(
                    &claimed_path,
                    format!(
                        "unsupported cluster event spool entry version {}",
                        entry.version
                    ),
                )?;
                continue;
            }

            claimed.push(ClaimedClusterEventBatch {
                path: claimed_path,
                pending_path,
                entry,
            });
        }

        Ok(claimed)
    }

    fn enforce_pending_retention(
        &self,
        limits: ClusterEventSpoolRetentionLimits,
    ) -> Result<(), StatsigError> {
        enforce_pending_retention_in_dir(&self.pending_dir(), limits)
    }

    fn pending_dir(&self) -> PathBuf {
        self.root.join(PENDING_SPOOL_DIRECTORY)
    }

    fn claimed_dir(&self) -> PathBuf {
        self.root.join(CLAIMED_SPOOL_DIRECTORY)
    }

    fn publish_pending_temp_file(
        &self,
        temp_path: &Path,
        sdk_key_hash: &str,
    ) -> Result<PathBuf, StatsigError> {
        let unix_second = current_unix_second()?;
        let timestamp = timestamp_for_unix_second(unix_second);

        loop {
            let file_name = spool_file_name(
                &timestamp,
                sdk_key_hash,
                self.file_identity.process_id,
                &self.file_identity.nonce,
                self.file_identity.next_sequence(),
            );
            let target_path = self.pending_dir().join(&file_name);
            match fs::hard_link(temp_path, &target_path) {
                Ok(()) => return Ok(target_path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    continue;
                }
                Err(error) => {
                    return Err(StatsigError::Cache(format!(
                        "failed to publish cluster event spool file {}: {error}",
                        target_path.display()
                    )));
                }
            }
        }
    }
}

impl ClusterEventSpoolFileIdentity {
    fn new() -> Self {
        Self {
            process_id: std::process::id(),
            nonce: Uuid::new_v4().simple().to_string(),
            next_sequence: AtomicU64::new(0),
        }
    }

    fn next_sequence(&self) -> u64 {
        self.next_sequence
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1)
    }
}

impl ClaimedClusterEventBatch {
    pub(super) fn delete(self) -> Result<(), StatsigError> {
        fs::remove_file(&self.path).map_err(|error| {
            StatsigError::Cache(format!(
                "failed to delete claimed cluster event spool file {}: {error}",
                self.path.display()
            ))
        })
    }

    pub(super) fn requeue(&self, options: &StatsigOptions) -> Result<(), StatsigError> {
        self.requeue_with_limits(retention_limits_for_options(options))
    }

    fn requeue_with_limits(
        &self,
        limits: ClusterEventSpoolRetentionLimits,
    ) -> Result<(), StatsigError> {
        rename_file(
            &self.path,
            &self.pending_path,
            "requeue cluster event spool batch",
        )?;
        let pending_dir = match self.pending_path.parent() {
            Some(directory) => directory,
            None => return Ok(()),
        };
        enforce_pending_retention_in_dir(pending_dir, limits)
    }
}

fn retention_limits_for_options(options: &StatsigOptions) -> ClusterEventSpoolRetentionLimits {
    ClusterEventSpoolRetentionLimits {
        max_pending_files: options.event_logging.max_pending_batches,
        max_pending_bytes: CLUSTER_EVENT_SPOOL_MAX_PENDING_BYTES,
    }
}

fn enforce_pending_retention_in_dir(
    pending_dir: &Path,
    limits: ClusterEventSpoolRetentionLimits,
) -> Result<(), StatsigError> {
    let files = pending_spool_files(pending_dir)?;
    let mut total_bytes = files
        .iter()
        .fold(0u64, |total, file| total.saturating_add(file.byte_count));
    let mut files = VecDeque::from(files);

    while files.len() > limits.max_pending_files || total_bytes > limits.max_pending_bytes {
        let file = match files.pop_front() {
            Some(file) => file,
            None => return Ok(()),
        };
        match fs::remove_file(&file.path) {
            Ok(()) => {
                total_bytes = total_bytes.saturating_sub(file.byte_count);
                debug!(
                    path = %file.path.display(),
                    byte_count = file.byte_count,
                    "pruned Statsig cluster event spool batch"
                );
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                total_bytes = total_bytes.saturating_sub(file.byte_count);
            }
            Err(error) => {
                return Err(StatsigError::Cache(format!(
                    "failed to prune cluster event spool file {}: {error}",
                    file.path.display()
                )));
            }
        }
    }

    Ok(())
}

fn pending_spool_files(directory: &Path) -> Result<Vec<PendingSpoolFile>, StatsigError> {
    let mut files = Vec::new();
    for path in sorted_files(directory)? {
        let metadata = match fs::metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(StatsigError::Cache(format!(
                    "failed to inspect cluster event spool file {}: {error}",
                    path.display()
                )));
            }
        };
        if !metadata.is_file() {
            continue;
        }
        files.push(PendingSpoolFile {
            path,
            byte_count: metadata.len(),
        });
    }
    files.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(files)
}

fn sorted_files(directory: &Path) -> Result<Vec<PathBuf>, StatsigError> {
    let read_dir = match fs::read_dir(directory) {
        Ok(read_dir) => read_dir,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(StatsigError::Cache(format!(
                "failed to read cluster event spool directory {}: {error}",
                directory.display()
            )));
        }
    };

    let mut files = Vec::new();
    for entry in read_dir {
        let entry = entry.map_err(|error| {
            StatsigError::Cache(format!(
                "failed to read cluster event spool directory entry {}: {error}",
                directory.display()
            ))
        })?;
        let path = entry.path();
        if !is_spool_file(&path) {
            continue;
        }
        files.push(path);
    }
    files.sort();
    Ok(files)
}

fn is_spool_file(path: &Path) -> bool {
    let Some(file_name) = path.file_name().and_then(|file_name| file_name.to_str()) else {
        return false;
    };

    parse_spool_file_name(file_name).is_some()
}

fn parse_spool_file_name(file_name: &str) -> Option<(&str, &str)> {
    let rest = file_name.strip_prefix(SPOOL_FILE_PREFIX)?;
    let rest = rest.strip_suffix(&format!(".{SPOOL_FILE_EXTENSION}"))?;
    let parts = rest.split('_').collect::<Vec<_>>();
    let (timestamp, sequence) = match parts.as_slice() {
        [timestamp, sequence] => (*timestamp, *sequence),
        [timestamp, process_id, nonce, sequence]
            if !process_id.is_empty() && is_spool_file_nonce(nonce) =>
        {
            (*timestamp, *sequence)
        }
        [timestamp, sdk_key_hash, process_id, nonce, sequence]
            if is_cache_hash(sdk_key_hash)
                && !process_id.is_empty()
                && is_spool_file_nonce(nonce) =>
        {
            (*timestamp, *sequence)
        }
        _ => return None,
    };
    if !is_spool_timestamp(timestamp) || sequence.is_empty() {
        return None;
    }
    if !sequence.chars().all(|character| character.is_ascii_digit()) {
        return None;
    }

    Some((timestamp, sequence))
}

fn is_spool_file_nonce(nonce: &str) -> bool {
    !nonce.is_empty()
        && nonce
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '-')
}

fn is_cache_hash(value: &str) -> bool {
    !value.is_empty() && value.chars().all(|character| character.is_ascii_digit())
}

fn is_spool_timestamp(timestamp: &str) -> bool {
    timestamp.len() == SPOOL_TIMESTAMP_LEN
        && timestamp.chars().enumerate().all(|(index, character)| {
            if index == 8 {
                character == 'T'
            } else {
                character.is_ascii_digit()
            }
        })
}

fn discard_invalid_spool_file(path: &Path, reason: String) -> Result<(), StatsigError> {
    debug!(
        path = %path.display(),
        reason,
        "discarding invalid Statsig cluster event spool batch"
    );

    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(StatsigError::Cache(format!(
            "failed to discard invalid cluster event spool file {}: {error}",
            path.display()
        ))),
    }
}

fn spool_file_name(
    timestamp: &str,
    sdk_key_hash: &str,
    process_id: u32,
    nonce: &str,
    sequence: u64,
) -> String {
    format!(
        "{SPOOL_FILE_PREFIX}{timestamp}_{sdk_key_hash}_{process_id}_{nonce}_{sequence:06}.{SPOOL_FILE_EXTENSION}"
    )
}

fn write_temp_file(directory: &Path, bytes: &[u8]) -> Result<PathBuf, StatsigError> {
    loop {
        let path = directory.join(format!(
            ".statsig-cluster-tmp-{}-{}.tmp",
            std::process::id(),
            Uuid::new_v4()
        ));
        let mut file = match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(StatsigError::Cache(format!(
                    "failed to create temp cluster event spool file {}: {error}",
                    path.display()
                )));
            }
        };
        if let Err(error) = file.write_all(bytes).and_then(|_| file.sync_all()) {
            let _ = fs::remove_file(&path);
            return Err(StatsigError::Cache(format!(
                "failed to write temp cluster event spool file {}: {error}",
                path.display()
            )));
        }

        return Ok(path);
    }
}

fn rename_file(
    source: &Path,
    destination: &Path,
    action: &'static str,
) -> Result<(), StatsigError> {
    match fs::rename(source, destination) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(StatsigError::Cache(format!(
            "failed to {action} from {} to {}: {error}",
            source.display(),
            destination.display()
        ))),
    }
}

fn current_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

#[cfg(test)]
impl ClusterEventSpool {
    pub(super) fn claim_pending_batches_for_tests(
        &self,
        max_batches: usize,
    ) -> Result<Vec<ClaimedClusterEventBatch>, StatsigError> {
        self.claim_pending_batches_with_limit(
            max_batches,
            ClusterEventSpoolRetentionLimits {
                max_pending_files: usize::MAX,
                max_pending_bytes: u64::MAX,
            },
        )
    }

    pub(super) fn prune_pending_batches_for_tests(
        &self,
        max_pending_files: usize,
        max_pending_bytes: u64,
    ) -> Result<(), StatsigError> {
        self.enforce_pending_retention(ClusterEventSpoolRetentionLimits {
            max_pending_files,
            max_pending_bytes,
        })
    }
}

#[cfg(test)]
impl ClaimedClusterEventBatch {
    pub(super) fn requeue_for_tests(
        &self,
        max_pending_files: usize,
        max_pending_bytes: u64,
    ) -> Result<(), StatsigError> {
        self.requeue_with_limits(ClusterEventSpoolRetentionLimits {
            max_pending_files,
            max_pending_bytes,
        })
    }
}
