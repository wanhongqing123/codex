use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use tracing::debug;
use uuid::Uuid;

use crate::error::StatsigError;

pub(crate) enum DiskCacheRead {
    Bytes(Vec<u8>),
    Missing,
    TooLarge { byte_len: u64, max_bytes: usize },
}

/// Small private file store shared by Statsig-provided adapters and sinks.
#[derive(Clone, Debug)]
pub(crate) struct DiskCacheStore {
    directory: PathBuf,
}

#[derive(Clone, Debug)]
pub(crate) enum AdapterCacheDirectory {
    Request,
    Fixed(PathBuf),
}

impl DiskCacheStore {
    pub(crate) fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
        }
    }

    pub(crate) fn default_directory() -> PathBuf {
        default_cache_directory()
    }

    pub(crate) fn read(
        &self,
        namespace: &str,
        cache_key: &str,
    ) -> Result<Option<Vec<u8>>, StatsigError> {
        let path = self.path_for_key(namespace, cache_key);
        match fs::read(&path) {
            Ok(bytes) => {
                debug!(
                    path = %path.display(),
                    namespace,
                    "read cached Statsig payload"
                );
                Ok(Some(bytes))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(StatsigError::Cache(format!(
                "failed to read {}: {error}",
                path.display()
            ))),
        }
    }

    pub(crate) fn read_with_limit(
        &self,
        namespace: &str,
        cache_key: &str,
        max_bytes: usize,
    ) -> Result<DiskCacheRead, StatsigError> {
        let path = self.path_for_key(namespace, cache_key);
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(DiskCacheRead::Missing);
            }
            Err(error) => {
                return Err(StatsigError::Cache(format!(
                    "failed to read {}: {error}",
                    path.display()
                )));
            }
        };

        match file.metadata() {
            Ok(metadata) if metadata.len() > max_bytes as u64 => {
                return Ok(DiskCacheRead::TooLarge {
                    byte_len: metadata.len(),
                    max_bytes,
                });
            }
            Ok(_) => {}
            Err(error) => {
                return Err(StatsigError::Cache(format!(
                    "failed to read {}: {error}",
                    path.display()
                )));
            }
        }

        match read_file_with_limit(file, &path, max_bytes)? {
            DiskCacheRead::Bytes(bytes) => {
                debug!(
                    path = %path.display(),
                    namespace,
                    "read cached Statsig payload"
                );
                Ok(DiskCacheRead::Bytes(bytes))
            }
            other => Ok(other),
        }
    }

    pub(crate) fn write_atomic(
        &self,
        namespace: &str,
        cache_key: &str,
        bytes: &[u8],
    ) -> Result<(), StatsigError> {
        let path = self.path_for_key(namespace, cache_key);
        let parent = match path.parent() {
            Some(parent) => parent,
            None => {
                return Err(StatsigError::Cache(format!(
                    "failed to resolve parent directory for {}",
                    path.display()
                )));
            }
        };
        fs::create_dir_all(parent).map_err(|error| {
            StatsigError::Cache(format!(
                "failed to create cache directory {}: {error}",
                parent.display()
            ))
        })?;

        let temp_path = self.write_temp_file(parent, bytes)?;
        match fs::rename(&temp_path, &path) {
            Ok(()) => {
                debug!(
                    path = %path.display(),
                    namespace,
                    "wrote cached Statsig payload"
                );
                Ok(())
            }
            Err(error) => {
                let _ = fs::remove_file(&temp_path);
                Err(StatsigError::Cache(format!(
                    "failed to publish cache file {}: {error}",
                    path.display()
                )))
            }
        }
    }

    pub(crate) fn delete(&self, namespace: &str, cache_key: &str) -> Result<(), StatsigError> {
        let path = self.path_for_key(namespace, cache_key);
        match fs::remove_file(&path) {
            Ok(()) => {
                debug!(
                    path = %path.display(),
                    namespace,
                    "deleted cached Statsig payload"
                );
                Ok(())
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(StatsigError::Cache(format!(
                "failed to delete {}: {error}",
                path.display()
            ))),
        }
    }

    fn path_for_key(&self, namespace: &str, cache_key: &str) -> PathBuf {
        if namespace == "evaluation" {
            return self
                .directory
                .join("evaluation")
                .join(prefixed_cache_file_name("evals_", cache_key));
        }

        if namespace == "event" {
            return self
                .directory
                .join("event")
                .join(prefixed_cache_file_name("evt_", cache_key));
        }

        if namespace == "metadata" {
            return self.directory.join(cache_file_name(cache_key));
        }

        self.directory
            .join(cache_path_component(namespace))
            .join(cache_file_name(cache_key))
    }

    fn write_temp_file(&self, parent: &Path, bytes: &[u8]) -> Result<PathBuf, StatsigError> {
        loop {
            let path = parent.join(format!(
                ".statsig-tmp-{}-{}.tmp",
                std::process::id(),
                Uuid::new_v4()
            ));
            let mut file = match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(StatsigError::Cache(format!(
                        "failed to create temp cache file {}: {error}",
                        path.display()
                    )));
                }
            };
            if let Err(error) = file.write_all(bytes).and_then(|_| file.sync_all()) {
                let _ = fs::remove_file(&path);
                return Err(StatsigError::Cache(format!(
                    "failed to write temp cache file {}: {error}",
                    path.display()
                )));
            }

            return Ok(path);
        }
    }
}

impl AdapterCacheDirectory {
    pub(crate) fn request() -> Self {
        Self::Request
    }

    pub(crate) fn fixed(directory: impl Into<PathBuf>) -> Self {
        Self::Fixed(directory.into())
    }

    pub(crate) fn store(&self, cache_root: Option<&Path>) -> DiskCacheStore {
        match self {
            Self::Request => {
                let directory = cache_root
                    .map(Path::to_path_buf)
                    .unwrap_or_else(DiskCacheStore::default_directory);
                DiskCacheStore::new(directory)
            }
            Self::Fixed(directory) => DiskCacheStore::new(directory.clone()),
        }
    }
}

fn read_file_with_limit(
    file: File,
    path: &Path,
    max_bytes: usize,
) -> Result<DiskCacheRead, StatsigError> {
    let read_limit = match max_bytes.checked_add(1) {
        Some(read_limit) => read_limit,
        None => {
            let mut bytes = Vec::new();
            let mut file = file;
            file.read_to_end(&mut bytes).map_err(|error| {
                StatsigError::Cache(format!("failed to read {}: {error}", path.display()))
            })?;
            return Ok(DiskCacheRead::Bytes(bytes));
        }
    };

    let mut bytes = Vec::new();
    let mut reader = file.take(read_limit as u64);
    reader.read_to_end(&mut bytes).map_err(|error| {
        StatsigError::Cache(format!("failed to read {}: {error}", path.display()))
    })?;
    if bytes.len() > max_bytes {
        return Ok(DiskCacheRead::TooLarge {
            byte_len: bytes.len() as u64,
            max_bytes,
        });
    }

    Ok(DiskCacheRead::Bytes(bytes))
}

fn cache_path_component(value: &str) -> String {
    let sanitized = value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' || character == '_' {
                character
            } else {
                '_'
            }
        })
        .collect::<String>();

    if sanitized.is_empty() {
        "empty".to_string()
    } else {
        sanitized
    }
}

fn cache_file_name(cache_key: &str) -> String {
    format!("{}.json", cache_path_component(cache_key))
}

fn prefixed_cache_file_name(prefix: &str, cache_key: &str) -> String {
    format!("{prefix}{}.json", cache_path_component(cache_key))
}

fn default_cache_directory() -> PathBuf {
    if let Some(directory) = std::env::var_os("STATSIG_RUST_CLIENT_CACHE_DIR") {
        return PathBuf::from(directory);
    }

    platform_cache_directory()
        .unwrap_or_else(std::env::temp_dir)
        .join("statsig-rust-client")
}

fn platform_cache_directory() -> Option<PathBuf> {
    if cfg!(target_os = "windows") {
        return std::env::var_os("LOCALAPPDATA").map(PathBuf::from);
    }

    if cfg!(target_os = "macos") {
        return std::env::var_os("HOME")
            .map(PathBuf::from)
            .map(|home| home.join("Library").join("Caches"));
    }

    std::env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .map(PathBuf::from)
                .map(|home| home.join(".cache"))
        })
}
