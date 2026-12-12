use crate::error::StatsigError;
use crate::internal::compression::{
    validate_brotli_quality, validate_brotli_window_size, validate_gzip_options,
    validate_zstd_level,
};

/// Shared compression configuration used by SDK payload encoders.
///
/// Default: [`CompressionConfig::Disabled`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CompressionConfig {
    /// Leave payload bytes uncompressed.
    #[default]
    Disabled,
    /// Encode payload bytes with gzip.
    ///
    /// Requires the `compression-gzip` Cargo feature.
    Gzip(GzipCompressionOptions),
    /// Encode payload bytes with Brotli.
    ///
    /// Requires the `compression-brotli` Cargo feature.
    Brotli(BrotliCompressionOptions),
    /// Encode payload bytes with zstd.
    ///
    /// Requires the `compression-zstd` Cargo feature.
    Zstd(ZstdCompressionOptions),
}

/// Compression knobs for gzip payload encoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GzipCompressionOptions {
    /// Compression level passed to the gzip encoder.
    ///
    /// Default: `1`. Valid range: `0` to `9`.
    pub level: u32,
}

/// Compression knobs for Brotli payload encoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BrotliCompressionOptions {
    /// Compression quality passed to the Brotli encoder.
    ///
    /// Default: `5`. Valid range: `0` to `11`.
    pub quality: u32,
    /// Sliding window size passed to the Brotli encoder.
    ///
    /// Default: `22`. Valid range: `10` to `24`.
    pub window_size: u32,
}

/// Compression knobs for zstd payload encoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ZstdCompressionOptions {
    /// Compression level passed to the zstd encoder.
    ///
    /// Default: `3`. Valid range: `-7` to `22`.
    pub level: i32,
    /// Includes a checksum in each compressed entry when enabled.
    ///
    /// Default: `false`.
    pub include_checksum: bool,
}

#[derive(Clone, Copy)]
struct CompressionOptionFields {
    compression: &'static str,
    gzip_level: &'static str,
    brotli_quality: &'static str,
    brotli_window_size: &'static str,
    zstd_level: &'static str,
}

const INITIALIZATION_CACHE_COMPRESSION_OPTION_FIELDS: CompressionOptionFields =
    CompressionOptionFields {
        compression: "initialization.cache_compression",
        gzip_level: "initialization.cache_compression.gzip.level",
        brotli_quality: "initialization.cache_compression.brotli.quality",
        brotli_window_size: "initialization.cache_compression.brotli.window_size",
        zstd_level: "initialization.cache_compression.zstd.level",
    };

const EVENT_CACHE_COMPRESSION_OPTION_FIELDS: CompressionOptionFields = CompressionOptionFields {
    compression: "event_logging.cache_compression",
    gzip_level: "event_logging.cache_compression.gzip.level",
    brotli_quality: "event_logging.cache_compression.brotli.quality",
    brotli_window_size: "event_logging.cache_compression.brotli.window_size",
    zstd_level: "event_logging.cache_compression.zstd.level",
};

const EVENT_LOGGING_COMPRESSION_OPTION_FIELDS: CompressionOptionFields = CompressionOptionFields {
    compression: "event_logging.compression",
    gzip_level: "event_logging.compression.gzip.level",
    brotli_quality: "event_logging.compression.brotli.quality",
    brotli_window_size: "event_logging.compression.brotli.window_size",
    zstd_level: "event_logging.compression.zstd.level",
};

impl Default for GzipCompressionOptions {
    fn default() -> Self {
        Self { level: 1 }
    }
}

impl Default for BrotliCompressionOptions {
    fn default() -> Self {
        Self {
            quality: 5,
            window_size: 22,
        }
    }
}

impl Default for ZstdCompressionOptions {
    fn default() -> Self {
        Self {
            level: 3,
            include_checksum: false,
        }
    }
}

impl CompressionConfig {
    pub(crate) fn validate_for_initialization_cache(self) -> Result<(), StatsigError> {
        self.validate_with_fields(INITIALIZATION_CACHE_COMPRESSION_OPTION_FIELDS)
    }

    pub(crate) fn validate_for_event_cache(self) -> Result<(), StatsigError> {
        self.validate_with_fields(EVENT_CACHE_COMPRESSION_OPTION_FIELDS)
    }

    pub(crate) fn validate_for_event_logging(self) -> Result<(), StatsigError> {
        self.validate_with_fields(EVENT_LOGGING_COMPRESSION_OPTION_FIELDS)
    }

    fn validate_with_fields(self, fields: CompressionOptionFields) -> Result<(), StatsigError> {
        match self {
            CompressionConfig::Disabled => Ok(()),
            CompressionConfig::Gzip(options) => {
                if !cfg!(feature = "compression-gzip") {
                    return Err(invalid_compression_option(
                        fields.compression,
                        "requires the `compression-gzip` Cargo feature",
                    ));
                }

                validate_gzip_options(options)
                    .map_err(|reason| invalid_compression_option(fields.gzip_level, reason))
            }
            CompressionConfig::Brotli(options) => {
                if !cfg!(feature = "compression-brotli") {
                    return Err(invalid_compression_option(
                        fields.compression,
                        "requires the `compression-brotli` Cargo feature",
                    ));
                }

                validate_brotli_quality(options.quality)
                    .map_err(|reason| invalid_compression_option(fields.brotli_quality, reason))?;
                validate_brotli_window_size(options.window_size)
                    .map_err(|reason| invalid_compression_option(fields.brotli_window_size, reason))
            }
            CompressionConfig::Zstd(options) => {
                if !cfg!(feature = "compression-zstd") {
                    return Err(invalid_compression_option(
                        fields.compression,
                        "requires the `compression-zstd` Cargo feature",
                    ));
                }

                validate_zstd_level(options.level)
                    .map_err(|reason| invalid_compression_option(fields.zstd_level, reason))
            }
        }
    }
}

fn invalid_compression_option(field: &'static str, reason: &'static str) -> StatsigError {
    StatsigError::InvalidOption { field, reason }
}
