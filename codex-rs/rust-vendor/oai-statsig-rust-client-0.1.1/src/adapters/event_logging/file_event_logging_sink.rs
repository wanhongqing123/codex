use std::cmp::Ordering as CmpOrdering;
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use tracing::debug;
use uuid::Uuid;

use crate::error::StatsigError;
use crate::internal::cache::sdk_key_cache_hash;
use crate::internal::compression::{CompressionCodec, compress_bytes};
use crate::internal::time::{current_unix_second, timestamp_for_unix_second};

use super::event_logging_payload::serialize_event_logging_payload;
use super::{
    EventBacklogSink, EventBacklogSinkFuture, EventBacklogWriteRequest, EventDeliveryRequest,
    EventDeliverySink, EventDeliverySinkFuture, EventLoggingAdapter, EventLoggingAdapterKind,
};

const EVENT_FILE_PREFIX: &str = "evt_";
const EVENT_FILE_SUFFIX_JSON: &str = ".json";
const EVENT_FILE_SUFFIX_GZIP: &str = ".json.gz";
const EVENT_FILE_SUFFIX_BROTLI: &str = ".json.br";
const EVENT_FILE_SUFFIX_ZSTD: &str = ".json.zst";
const EVENT_FILE_SUFFIXES: [&str; 4] = [
    EVENT_FILE_SUFFIX_JSON,
    EVENT_FILE_SUFFIX_GZIP,
    EVENT_FILE_SUFFIX_BROTLI,
    EVENT_FILE_SUFFIX_ZSTD,
];
const EVENT_TIMESTAMP_LEN: usize = 15;
const STATE_SEQUENCE_BITS: u64 = 32;
const STATE_SEQUENCE_MASK: u64 = (1_u64 << STATE_SEQUENCE_BITS) - 1;

/// File-backed event logging sink that stores flushed event batches on disk.
///
/// This sink serializes and optionally compresses event logging payloads
/// before persisting them to the filesystem. It does not perform any network I/O.
/// Completed files are named `evt_YYYYMMDDTHHMMSS_SDKHASH_001.json`,
/// `evt_YYYYMMDDTHHMMSS_SDKHASH_001.json.gz`,
/// `evt_YYYYMMDDTHHMMSS_SDKHASH_001.json.br`, or
/// `evt_YYYYMMDDTHHMMSS_SDKHASH_001.json.zst`, depending on the configured
/// [`crate::adapters::CompressionConfig`].
#[derive(Debug)]
pub struct FileEventLoggingSink {
    directory: PathBuf,
    max_files: usize,
    last_write_state: AtomicU64,
}

/// Pending event log file passed to [`FileEventLoggingSink::process_pending`].
#[derive(Debug)]
pub struct FileEventLogEntry {
    path: PathBuf,
    payload: Vec<u8>,
}

/// Action to take after processing one pending event log file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileEventLogDisposition {
    /// Remove the file after the handler successfully processed it.
    Remove,
    /// Keep the file on disk for a later processing attempt.
    Keep,
}

/// Summary returned after processing pending event log files.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FileEventLogProcessSummary {
    /// Number of event log files passed to the handler.
    pub processed: usize,
    /// Number of event log files removed after successful processing.
    pub removed: usize,
    /// Number of event log files left on disk after successful processing.
    pub kept: usize,
}

#[derive(Debug)]
struct CompletedEventFile {
    path: PathBuf,
    timestamp: String,
    sequence: u64,
}

struct EncodedEventPayload {
    bytes: Vec<u8>,
    file_suffix: &'static str,
}

impl FileEventLoggingSink {
    /// Creates a file event logging sink rooted at the provided directory.
    ///
    /// `max_files` controls how many completed event batch files are retained.
    /// It must be greater than zero.
    pub fn new(directory: impl Into<PathBuf>, max_files: usize) -> Result<Self, StatsigError> {
        if max_files == 0 {
            return Err(StatsigError::InvalidOption {
                field: "event_logging.file.max_files",
                reason: "must be greater than zero",
            });
        }

        Ok(Self {
            directory: directory.into(),
            max_files,
            last_write_state: AtomicU64::new(0),
        })
    }

    /// Returns the directory used to store event log files.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Returns the maximum number of completed event log files retained.
    pub fn max_files(&self) -> usize {
        self.max_files
    }

    /// Converts this sink into a file event logging adapter.
    ///
    /// The returned adapter writes both delivered batches and undelivered
    /// shutdown batches to the configured file directory.
    pub fn into_adapter(self) -> EventLoggingAdapter {
        EventLoggingAdapter::new()
            .with_kind(EventLoggingAdapterKind::File)
            .with_delivery_sink(self.clone())
            .with_backlog_sink(self)
    }

    /// Processes completed event log files in oldest-first order.
    ///
    /// The handler receives one file at a time with the raw bytes stored on
    /// disk. Returning
    /// [`FileEventLogDisposition::Remove`] deletes that file after the handler
    /// succeeds; returning [`FileEventLogDisposition::Keep`] leaves it on disk.
    /// If the handler returns an error, processing stops and the current file
    /// is left untouched.
    pub async fn process_pending<F, Fut>(
        directory: impl AsRef<Path>,
        mut handler: F,
    ) -> Result<FileEventLogProcessSummary, StatsigError>
    where
        F: FnMut(FileEventLogEntry) -> Fut,
        Fut: Future<Output = Result<FileEventLogDisposition, StatsigError>>,
    {
        let mut summary = FileEventLogProcessSummary::default();
        let files = completed_event_files(directory.as_ref())?;

        for file in files {
            let payload = match fs::read(&file.path) {
                Ok(payload) => payload,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(file_error("read", &file.path, error)),
            };

            let path = file.path;
            let entry = FileEventLogEntry {
                path: path.clone(),
                payload,
            };
            let disposition = handler(entry).await?;
            summary.processed += 1;

            match disposition {
                FileEventLogDisposition::Remove => {
                    remove_file_if_present(&path)?;
                    summary.removed += 1;
                }
                FileEventLogDisposition::Keep => {
                    summary.kept += 1;
                }
            }
        }

        Ok(summary)
    }

    fn write_events(&self, request: EventDeliveryRequest<'_>) -> Result<(), StatsigError> {
        if request.events.is_empty() {
            return Ok(());
        }

        let payload = encode_event_payload(&request)?;
        fs::create_dir_all(&self.directory)
            .map_err(|error| file_error("create directory", &self.directory, error))?;
        prune_completed_files(&self.directory, self.max_files.saturating_sub(1))?;

        let temp_path = write_temp_file(&self.directory, &payload.bytes)?;
        let sdk_key_hash = sdk_key_cache_hash(request.sdk_key);
        let final_path =
            match self.publish_temp_file(&temp_path, payload.file_suffix, &sdk_key_hash) {
                Ok(path) => path,
                Err(error) => {
                    let _ = fs::remove_file(&temp_path);
                    return Err(error);
                }
            };

        let _ = fs::remove_file(&temp_path);
        debug!(
            path = %final_path.display(),
            event_count = request.events.len(),
            "wrote Statsig event log file"
        );

        if let Err(error) = prune_completed_files(&self.directory, self.max_files) {
            debug!(
                error = %error,
                directory = %self.directory.display(),
                "failed to prune old Statsig event log files after write"
            );
        }
        Ok(())
    }

    fn write_backlog_events(
        &self,
        request: EventBacklogWriteRequest<'_>,
    ) -> Result<(), StatsigError> {
        self.write_events(EventDeliveryRequest {
            sdk_key: request.sdk_key,
            session_id: request.session_id,
            stable_id: request.stable_id,
            cache_root: request.cache_root,
            events: request.events,
            options: request.options,
            flush_type: request.flush_type,
            flushing_interval: request.flushing_interval,
            retry_count: request.retry_count,
        })
    }

    fn publish_temp_file(
        &self,
        temp_path: &Path,
        file_suffix: &'static str,
        sdk_key_hash: &str,
    ) -> Result<PathBuf, StatsigError> {
        let unix_second = current_unix_second()?;
        let timestamp = timestamp_for_unix_second(unix_second);
        let mut sequence = self.next_sequence(unix_second);

        loop {
            if event_file_sequence_exists(&self.directory, &timestamp, sdk_key_hash, sequence)? {
                sequence += 1;
                continue;
            }

            let final_path = self.directory.join(event_file_name(
                &timestamp,
                sdk_key_hash,
                sequence,
                file_suffix,
            ));
            match fs::hard_link(temp_path, &final_path) {
                Ok(()) => {
                    self.record_sequence_at_least(unix_second, sequence);
                    return Ok(final_path);
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    sequence += 1;
                    continue;
                }
                Err(error) => {
                    return Err(file_error("publish", &final_path, error));
                }
            }
        }
    }

    fn next_sequence(&self, unix_second: u64) -> u64 {
        let state_second = state_second(unix_second);

        loop {
            let current = self.last_write_state.load(Ordering::Relaxed);
            let current_second = current >> STATE_SEQUENCE_BITS;
            let current_sequence = current & STATE_SEQUENCE_MASK;
            let next_sequence = if current_second == state_second {
                current_sequence.saturating_add(1)
            } else {
                1
            };
            let next = pack_write_state(state_second, next_sequence);

            if self
                .last_write_state
                .compare_exchange(current, next, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return next_sequence;
            }
        }
    }

    fn record_sequence_at_least(&self, unix_second: u64, sequence: u64) {
        let state_second = state_second(unix_second);

        loop {
            let current = self.last_write_state.load(Ordering::Relaxed);
            let current_second = current >> STATE_SEQUENCE_BITS;
            let current_sequence = current & STATE_SEQUENCE_MASK;
            if current_second != state_second || current_sequence >= sequence {
                return;
            }

            let next = pack_write_state(state_second, sequence);
            if self
                .last_write_state
                .compare_exchange(current, next, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return;
            }
        }
    }
}

impl Clone for FileEventLoggingSink {
    fn clone(&self) -> Self {
        Self {
            directory: self.directory.clone(),
            max_files: self.max_files,
            last_write_state: AtomicU64::new(self.last_write_state.load(Ordering::Relaxed)),
        }
    }
}

impl FileEventLogEntry {
    /// Returns the path to the event log file being processed.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the raw payload bytes stored in the event log file.
    ///
    /// These bytes are compressed when the file path has a compressed payload
    /// suffix such as `.json.gz`, `.json.br`, or `.json.zst`.
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// Consumes the entry and returns its raw payload bytes.
    ///
    /// These bytes are compressed when the file path has a compressed payload
    /// suffix such as `.json.gz`, `.json.br`, or `.json.zst`.
    pub fn into_payload(self) -> Vec<u8> {
        self.payload
    }
}

impl EventDeliverySink for FileEventLoggingSink {
    fn deliver_batch<'a>(
        &'a self,
        request: EventDeliveryRequest<'a>,
    ) -> EventDeliverySinkFuture<'a> {
        Box::pin(async move { self.write_events(request) })
    }
}

impl EventBacklogSink for FileEventLoggingSink {
    fn store_undelivered_batch<'a>(
        &'a self,
        request: EventBacklogWriteRequest<'a>,
    ) -> EventBacklogSinkFuture<'a> {
        Box::pin(async move { self.write_backlog_events(request) })
    }
}

fn write_temp_file(directory: &Path, payload: &[u8]) -> Result<PathBuf, StatsigError> {
    loop {
        let path = directory.join(format!(
            "evt-tmp-{}-{}.tmp",
            std::process::id(),
            Uuid::new_v4()
        ));
        let mut file = match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(file_error("create", &path, error)),
        };

        file.write_all(payload)
            .map_err(|error| file_error("write", &path, error))?;
        return Ok(path);
    }
}

fn encode_event_payload(
    request: &EventDeliveryRequest<'_>,
) -> Result<EncodedEventPayload, StatsigError> {
    let bytes = serialize_event_logging_payload(request)?;
    let compressed =
        compress_bytes(&bytes, request.options.event_logging.compression).map_err(|error| {
            StatsigError::Cache(format!("failed to compress event log payload: {error}"))
        })?;

    let Some(compressed) = compressed else {
        return Ok(EncodedEventPayload {
            bytes,
            file_suffix: EVENT_FILE_SUFFIX_JSON,
        });
    };

    Ok(EncodedEventPayload {
        bytes: compressed.bytes,
        file_suffix: file_suffix_for_compression(compressed.codec),
    })
}

fn file_suffix_for_compression(codec: CompressionCodec) -> &'static str {
    match codec {
        CompressionCodec::Gzip => EVENT_FILE_SUFFIX_GZIP,
        CompressionCodec::Brotli => EVENT_FILE_SUFFIX_BROTLI,
        CompressionCodec::Zstd => EVENT_FILE_SUFFIX_ZSTD,
    }
}

fn prune_completed_files(directory: &Path, max_files: usize) -> Result<(), StatsigError> {
    let files = completed_event_files(directory)?;
    let remove_count = files.len().saturating_sub(max_files);
    for file in files.into_iter().take(remove_count) {
        remove_file_if_present(&file.path)?;
    }

    Ok(())
}

fn event_file_sequence_exists(
    directory: &Path,
    timestamp: &str,
    sdk_key_hash: &str,
    sequence: u64,
) -> Result<bool, StatsigError> {
    for file_suffix in EVENT_FILE_SUFFIXES {
        let path = directory.join(event_file_name(
            timestamp,
            sdk_key_hash,
            sequence,
            file_suffix,
        ));
        match fs::metadata(&path) {
            Ok(_) => return Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(file_error("read metadata for", &path, error)),
        }
    }

    Ok(false)
}

fn completed_event_files(directory: &Path) -> Result<Vec<CompletedEventFile>, StatsigError> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(file_error("read directory", directory, error)),
    };

    let mut files = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| file_error("read directory entry", directory, error))?;
        let file_type = entry
            .file_type()
            .map_err(|error| file_error("read file type", &entry.path(), error))?;
        if !file_type.is_file() {
            continue;
        }

        let file_name = entry.file_name();
        let Some(file_name) = file_name.to_str() else {
            continue;
        };
        let Some((timestamp, sequence)) = parse_event_file_name(file_name) else {
            continue;
        };

        files.push(CompletedEventFile {
            path: entry.path(),
            timestamp,
            sequence,
        });
    }

    files.sort_by(compare_completed_event_files);
    Ok(files)
}

fn compare_completed_event_files(
    left: &CompletedEventFile,
    right: &CompletedEventFile,
) -> CmpOrdering {
    left.timestamp
        .cmp(&right.timestamp)
        .then_with(|| left.sequence.cmp(&right.sequence))
        .then_with(|| left.path.cmp(&right.path))
}

fn parse_event_file_name(file_name: &str) -> Option<(String, u64)> {
    let rest = file_name.strip_prefix(EVENT_FILE_PREFIX)?;
    let rest = strip_event_file_suffix(rest)?;
    let parts = rest.split('_').collect::<Vec<_>>();
    let (timestamp, sequence) = match parts.as_slice() {
        [timestamp, sequence] => (*timestamp, *sequence),
        [timestamp, sdk_key_hash, sequence] if is_cache_hash(sdk_key_hash) => {
            (*timestamp, *sequence)
        }
        _ => return None,
    };
    if !is_event_timestamp(timestamp) || sequence.is_empty() {
        return None;
    }
    if !sequence.chars().all(|character| character.is_ascii_digit()) {
        return None;
    }

    let sequence = sequence.parse::<u64>().ok()?;
    Some((timestamp.to_string(), sequence))
}

fn strip_event_file_suffix(file_name: &str) -> Option<&str> {
    for suffix in EVENT_FILE_SUFFIXES {
        if let Some(stem) = file_name.strip_suffix(suffix) {
            return Some(stem);
        }
    }

    None
}

fn is_cache_hash(value: &str) -> bool {
    !value.is_empty() && value.chars().all(|character| character.is_ascii_digit())
}

fn is_event_timestamp(timestamp: &str) -> bool {
    timestamp.len() == EVENT_TIMESTAMP_LEN
        && timestamp.chars().enumerate().all(|(index, character)| {
            if index == 8 {
                character == 'T'
            } else {
                character.is_ascii_digit()
            }
        })
}

fn remove_file_if_present(path: &Path) -> Result<(), StatsigError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(file_error("remove", path, error)),
    }
}

fn event_file_name(
    timestamp: &str,
    sdk_key_hash: &str,
    sequence: u64,
    file_suffix: &str,
) -> String {
    format!("{EVENT_FILE_PREFIX}{timestamp}_{sdk_key_hash}_{sequence:03}{file_suffix}")
}

fn state_second(unix_second: u64) -> u64 {
    unix_second.min(u32::MAX as u64)
}

fn pack_write_state(unix_second: u64, sequence: u64) -> u64 {
    (unix_second << STATE_SEQUENCE_BITS) | sequence.min(STATE_SEQUENCE_MASK)
}

fn file_error(action: &'static str, path: &Path, error: std::io::Error) -> StatsigError {
    StatsigError::Cache(format!(
        "failed to {action} event log file {}: {error}",
        path.display()
    ))
}

#[cfg(test)]
impl FileEventLoggingSink {
    pub(super) fn publish_json_temp_file_for_tests(
        &self,
        temp_path: &Path,
    ) -> Result<PathBuf, StatsigError> {
        self.publish_temp_file(temp_path, EVENT_FILE_SUFFIX_JSON, "12345")
    }
}

#[cfg(test)]
pub(super) fn write_temp_file_for_tests(
    directory: &Path,
    payload: &[u8],
) -> Result<PathBuf, StatsigError> {
    write_temp_file(directory, payload)
}
