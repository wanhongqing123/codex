use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::timeout;
use tracing::debug;
use uuid::Uuid;

use crate::error::StatsigError;
use crate::http_client::shared_http_client;
use crate::internal::cache::sdk_key_cache_hash;
use crate::internal::disk_cache::DiskCacheStore;
use crate::internal::network::{
    buffered_response_body, enforce_request_body_byte_limit, populate_url, post_request,
};
use crate::internal::time::{current_unix_second, timestamp_for_unix_second};

use super::{
    SdkExceptionAdapter, SdkExceptionBacklogDelivery, SdkExceptionBacklogDrainRequest,
    SdkExceptionBacklogSink, SdkExceptionBacklogSinkFuture, SdkExceptionBacklogSource,
    SdkExceptionBacklogSourceFuture, SdkExceptionDeliverySink, SdkExceptionDeliverySinkFuture,
    SdkExceptionReportRequest,
};

const SDK_EXCEPTION_BACKLOG_DIRECTORY: &str = "sdk_exception";
const PENDING_BACKLOG_DIRECTORY: &str = "pending";
const CLAIMED_BACKLOG_DIRECTORY: &str = "claimed";
const BACKLOG_FILE_PREFIX: &str = "excp_";
const BACKLOG_FILE_EXTENSION: &str = "json";
const BACKLOG_TIMESTAMP_LEN: usize = 15;
const BACKLOG_ENTRY_VERSION: u32 = 1;

/// Disk-backed SDK exception backlog source and backlog sink.
#[derive(Clone, Debug)]
pub struct FileSdkExceptionBacklogStore {
    root: PathBuf,
    file_identity: Arc<SdkExceptionBacklogFileIdentity>,
}

/// HTTP-backed SDK exception delivery sink.
///
/// Requests use the SDK's shared HTTP client and connection pool.
#[derive(Clone, Debug, Default)]
pub struct HttpSdkExceptionDeliverySink;

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct SdkExceptionBacklogEntry {
    version: u32,
    sdk_key: String,
    tag: String,
    exception: String,
    dedupe_key: String,
    bypass_dedupe: bool,
    info: Value,
    extra: Value,
    created_at: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SdkExceptionBacklogWriteEntry<'a> {
    version: u32,
    sdk_key: &'a str,
    tag: &'a str,
    exception: &'a str,
    dedupe_key: &'a str,
    bypass_dedupe: bool,
    info: &'a Value,
    extra: &'a Value,
    created_at: u64,
}

#[derive(Debug)]
struct ClaimedSdkExceptionReport {
    path: PathBuf,
    pending_path: PathBuf,
    entry: SdkExceptionBacklogEntry,
}

#[derive(Debug)]
struct SdkExceptionBacklogFileIdentity {
    process_id: u32,
    nonce: String,
    next_sequence: AtomicU64,
}

impl Default for SdkExceptionAdapter {
    fn default() -> Self {
        SdkExceptionAdapter::new().with_delivery_sink(HttpSdkExceptionDeliverySink)
    }
}

impl FileSdkExceptionBacklogStore {
    /// Creates a file SDK exception backlog store using the provided cache directory.
    pub fn with_cache_directory(directory: impl Into<PathBuf>) -> Self {
        Self {
            root: directory.into().join(SDK_EXCEPTION_BACKLOG_DIRECTORY),
            file_identity: Arc::new(SdkExceptionBacklogFileIdentity::new()),
        }
    }

    async fn drain_backlog_impl(
        &self,
        request: SdkExceptionBacklogDrainRequest<'_>,
        delivery: SdkExceptionBacklogDelivery<'_>,
    ) -> Result<(), StatsigError> {
        if request.options.disable_all_logging || request.options.disable_all_caching {
            return Ok(());
        }

        self.recover_claimed_reports()?;
        for claimed in self.claim_pending_reports()? {
            let delivery_request = SdkExceptionReportRequest {
                sdk_key: &claimed.entry.sdk_key,
                session_id: request.session_id,
                cache_root: request.cache_root,
                options: request.options,
                tag: &claimed.entry.tag,
                exception: &claimed.entry.exception,
                dedupe_key: &claimed.entry.dedupe_key,
                bypass_dedupe: claimed.entry.bypass_dedupe,
                info: &claimed.entry.info,
                extra: &claimed.entry.extra,
            };

            if let Err(error) = delivery.deliver_report(delivery_request).await {
                claimed.requeue()?;
                return Err(error);
            }

            claimed.delete()?;
            debug!("drained Statsig SDK exception backlog report");
        }

        Ok(())
    }

    fn store_undelivered_report_impl(
        &self,
        request: SdkExceptionReportRequest<'_>,
    ) -> Result<(), StatsigError> {
        if request.options.disable_all_logging {
            return Ok(());
        }
        if request.options.disable_all_caching {
            return Err(StatsigError::Cache(
                "SDK exception backlog is disabled".to_string(),
            ));
        }

        let entry = SdkExceptionBacklogWriteEntry {
            version: BACKLOG_ENTRY_VERSION,
            sdk_key: request.sdk_key,
            tag: request.tag,
            exception: request.exception,
            dedupe_key: request.dedupe_key,
            bypass_dedupe: request.bypass_dedupe,
            info: request.info,
            extra: request.extra,
            created_at: current_time_ms(),
        };
        let bytes = serde_json::to_vec(&entry)?;
        let pending_dir = self.pending_dir();
        fs::create_dir_all(&pending_dir).map_err(|error| {
            StatsigError::Cache(format!(
                "failed to create SDK exception backlog directory {}: {error}",
                pending_dir.display()
            ))
        })?;

        let temp_path = write_temp_file(&pending_dir, &bytes)?;
        let sdk_key_hash = sdk_key_cache_hash(request.sdk_key);
        let target_path = match self.publish_pending_temp_file(&temp_path, &sdk_key_hash) {
            Ok(path) => path,
            Err(error) => {
                let _ = fs::remove_file(&temp_path);
                return Err(error);
            }
        };
        let _ = fs::remove_file(&temp_path);
        debug!(
            path = %target_path.display(),
            "wrote Statsig SDK exception backlog report"
        );
        Ok(())
    }

    fn recover_claimed_reports(&self) -> Result<(), StatsigError> {
        for path in sorted_files(&self.claimed_dir())? {
            let Some(file_name) = path.file_name() else {
                continue;
            };
            let pending_path = self.pending_dir().join(file_name);
            fs::create_dir_all(self.pending_dir()).map_err(|error| {
                StatsigError::Cache(format!(
                    "failed to create SDK exception backlog directory {}: {error}",
                    self.pending_dir().display()
                ))
            })?;
            rename_file(&path, &pending_path, "recover SDK exception backlog report")?;
        }

        Ok(())
    }

    fn claim_pending_reports(&self) -> Result<Vec<ClaimedSdkExceptionReport>, StatsigError> {
        let mut claimed = Vec::new();
        for pending_path in sorted_files(&self.pending_dir())? {
            let Some(file_name) = pending_path.file_name() else {
                continue;
            };
            fs::create_dir_all(self.claimed_dir()).map_err(|error| {
                StatsigError::Cache(format!(
                    "failed to create SDK exception claimed directory {}: {error}",
                    self.claimed_dir().display()
                ))
            })?;
            let claimed_path = self.claimed_dir().join(file_name);
            match fs::rename(&pending_path, &claimed_path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(StatsigError::Cache(format!(
                        "failed to claim SDK exception backlog file {}: {error}",
                        pending_path.display()
                    )));
                }
            }

            let bytes = fs::read(&claimed_path).map_err(|error| {
                StatsigError::Cache(format!(
                    "failed to read claimed SDK exception backlog file {}: {error}",
                    claimed_path.display()
                ))
            })?;
            let entry = match serde_json::from_slice::<SdkExceptionBacklogEntry>(&bytes) {
                Ok(entry) => entry,
                Err(error) => {
                    discard_invalid_backlog_file(&claimed_path, error.to_string())?;
                    continue;
                }
            };
            if entry.version != BACKLOG_ENTRY_VERSION {
                discard_invalid_backlog_file(
                    &claimed_path,
                    format!(
                        "unsupported SDK exception backlog entry version {}",
                        entry.version
                    ),
                )?;
                continue;
            }

            claimed.push(ClaimedSdkExceptionReport {
                path: claimed_path,
                pending_path,
                entry,
            });
        }

        Ok(claimed)
    }

    fn pending_dir(&self) -> PathBuf {
        self.root.join(PENDING_BACKLOG_DIRECTORY)
    }

    fn claimed_dir(&self) -> PathBuf {
        self.root.join(CLAIMED_BACKLOG_DIRECTORY)
    }

    fn publish_pending_temp_file(
        &self,
        temp_path: &Path,
        sdk_key_hash: &str,
    ) -> Result<PathBuf, StatsigError> {
        let unix_second = current_unix_second()?;
        let timestamp = timestamp_for_unix_second(unix_second);

        loop {
            let file_name = backlog_file_name(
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
                        "failed to publish SDK exception backlog file {}: {error}",
                        target_path.display()
                    )));
                }
            }
        }
    }
}

impl SdkExceptionBacklogFileIdentity {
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

impl Default for FileSdkExceptionBacklogStore {
    fn default() -> Self {
        Self::with_cache_directory(DiskCacheStore::default_directory())
    }
}

impl SdkExceptionBacklogSource for FileSdkExceptionBacklogStore {
    fn drain_backlog<'a>(
        &'a self,
        request: SdkExceptionBacklogDrainRequest<'a>,
        delivery: SdkExceptionBacklogDelivery<'a>,
    ) -> SdkExceptionBacklogSourceFuture<'a> {
        Box::pin(async move { self.drain_backlog_impl(request, delivery).await })
    }
}

impl SdkExceptionBacklogSink for FileSdkExceptionBacklogStore {
    fn store_undelivered_report<'a>(
        &'a self,
        request: SdkExceptionReportRequest<'a>,
    ) -> SdkExceptionBacklogSinkFuture<'a> {
        Box::pin(async move { self.store_undelivered_report_impl(request) })
    }
}

impl SdkExceptionDeliverySink for HttpSdkExceptionDeliverySink {
    fn deliver_report<'a>(
        &'a self,
        request: SdkExceptionReportRequest<'a>,
    ) -> SdkExceptionDeliverySinkFuture<'a> {
        Box::pin(async move { post_sdk_exception(request).await })
    }
}

impl ClaimedSdkExceptionReport {
    fn delete(self) -> Result<(), StatsigError> {
        fs::remove_file(&self.path).map_err(|error| {
            StatsigError::Cache(format!(
                "failed to delete claimed SDK exception backlog file {}: {error}",
                self.path.display()
            ))
        })
    }

    fn requeue(&self) -> Result<(), StatsigError> {
        rename_file(
            &self.path,
            &self.pending_path,
            "requeue SDK exception backlog report",
        )
    }
}

async fn post_sdk_exception(request: SdkExceptionReportRequest<'_>) -> Result<(), StatsigError> {
    if request.options.disable_all_logging {
        return Ok(());
    }

    let network_timeout = request.options.network.timeout;

    match timeout(network_timeout, post_sdk_exception_impl(request)).await {
        Ok(result) => result,
        Err(_) => Err(StatsigError::NetworkTimeout(network_timeout)),
    }
}

async fn post_sdk_exception_impl(
    request: SdkExceptionReportRequest<'_>,
) -> Result<(), StatsigError> {
    let client = shared_http_client(request.options)?;
    let body = json!({
        "tag": request.tag,
        "info": request.info.to_string(),
        "exception": request.exception,
        "dedupeKey": request.dedupe_key,
        "bypassDedupe": request.bypass_dedupe,
        "extra": request.extra,
    });
    let body = serde_json::to_vec(&body)?;
    enforce_request_body_byte_limit(body.len(), request.options.network.request_body_byte_limit)?;
    let url = populate_url(
        request.options.sdk_exception_url(),
        request.sdk_key,
        request.session_id,
        None,
    );

    let http_request = post_request(&url)?
        .header("content-type", "application/json")
        .header("STATSIG-SDK-TYPE", "rust-client")
        .header("STATSIG-SDK-VERSION", env!("CARGO_PKG_VERSION"))
        .body(bytes::Bytes::from(body))
        .map_err(|error| StatsigError::Network(error.to_string()))?;

    let response = client.send(http_request, request.options.network).await?;

    let status = response.status();
    let body = buffered_response_body(response, request.options.network.response_body_byte_limit)?;
    if status.is_success() {
        return Ok(());
    }

    debug!(
        status = status.as_u16(),
        "Statsig SDK exception endpoint returned non-success status"
    );
    Err(StatsigError::Http {
        status: status.as_u16(),
        body: String::from_utf8(body.to_vec())?,
        sdk_region: None,
    })
}

fn sorted_files(directory: &Path) -> Result<Vec<PathBuf>, StatsigError> {
    let read_dir = match fs::read_dir(directory) {
        Ok(read_dir) => read_dir,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(StatsigError::Cache(format!(
                "failed to read SDK exception backlog directory {}: {error}",
                directory.display()
            )));
        }
    };

    let mut files = Vec::new();
    for entry in read_dir {
        let entry = entry.map_err(|error| {
            StatsigError::Cache(format!(
                "failed to read SDK exception backlog directory entry {}: {error}",
                directory.display()
            ))
        })?;
        let path = entry.path();
        if !is_backlog_file(&path) {
            continue;
        }
        files.push(path);
    }
    files.sort();
    Ok(files)
}

fn is_backlog_file(path: &Path) -> bool {
    let Some(file_name) = path.file_name().and_then(|file_name| file_name.to_str()) else {
        return false;
    };

    parse_backlog_file_name(file_name).is_some()
}

fn parse_backlog_file_name(file_name: &str) -> Option<(&str, &str)> {
    let rest = file_name.strip_prefix(BACKLOG_FILE_PREFIX)?;
    let rest = rest.strip_suffix(&format!(".{BACKLOG_FILE_EXTENSION}"))?;
    let parts = rest.split('_').collect::<Vec<_>>();
    let (timestamp, sequence) = match parts.as_slice() {
        [timestamp, sequence] => (*timestamp, *sequence),
        [timestamp, process_id, nonce, sequence]
            if !process_id.is_empty() && is_backlog_file_nonce(nonce) =>
        {
            (*timestamp, *sequence)
        }
        [timestamp, sdk_key_hash, process_id, nonce, sequence]
            if is_cache_hash(sdk_key_hash)
                && !process_id.is_empty()
                && is_backlog_file_nonce(nonce) =>
        {
            (*timestamp, *sequence)
        }
        _ => return None,
    };
    if !is_backlog_timestamp(timestamp) || sequence.is_empty() {
        return None;
    }
    if !sequence.chars().all(|character| character.is_ascii_digit()) {
        return None;
    }

    Some((timestamp, sequence))
}

fn is_backlog_file_nonce(nonce: &str) -> bool {
    !nonce.is_empty()
        && nonce
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '-')
}

fn is_cache_hash(value: &str) -> bool {
    !value.is_empty() && value.chars().all(|character| character.is_ascii_digit())
}

fn is_backlog_timestamp(timestamp: &str) -> bool {
    timestamp.len() == BACKLOG_TIMESTAMP_LEN
        && timestamp.chars().enumerate().all(|(index, character)| {
            if index == 8 {
                character == 'T'
            } else {
                character.is_ascii_digit()
            }
        })
}

fn discard_invalid_backlog_file(path: &Path, reason: String) -> Result<(), StatsigError> {
    debug!(
        path = %path.display(),
        reason,
        "discarding invalid Statsig SDK exception backlog report"
    );

    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(StatsigError::Cache(format!(
            "failed to discard invalid SDK exception backlog file {}: {error}",
            path.display()
        ))),
    }
}

fn backlog_file_name(
    timestamp: &str,
    sdk_key_hash: &str,
    process_id: u32,
    nonce: &str,
    sequence: u64,
) -> String {
    format!(
        "{BACKLOG_FILE_PREFIX}{timestamp}_{sdk_key_hash}_{process_id}_{nonce}_{sequence:06}.{BACKLOG_FILE_EXTENSION}"
    )
}

fn write_temp_file(directory: &Path, bytes: &[u8]) -> Result<PathBuf, StatsigError> {
    loop {
        let path = directory.join(format!(
            ".statsig-sdk-exception-tmp-{}-{}.tmp",
            std::process::id(),
            Uuid::new_v4()
        ));
        let mut file = match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(StatsigError::Cache(format!(
                    "failed to create temp SDK exception backlog file {}: {error}",
                    path.display()
                )));
            }
        };
        if let Err(error) = file.write_all(bytes).and_then(|_| file.sync_all()) {
            let _ = fs::remove_file(&path);
            return Err(StatsigError::Cache(format!(
                "failed to write temp SDK exception backlog file {}: {error}",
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
