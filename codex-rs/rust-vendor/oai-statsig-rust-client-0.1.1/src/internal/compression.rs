#[cfg(any(
    feature = "compression-brotli",
    feature = "compression-gzip",
    feature = "compression-zstd"
))]
use std::io::Read;
#[cfg(any(
    feature = "compression-brotli",
    feature = "compression-gzip",
    feature = "compression-zstd"
))]
use std::io::Write;

#[cfg(feature = "compression-gzip")]
use flate2::Compression;
#[cfg(feature = "compression-gzip")]
use flate2::read::GzDecoder;
#[cfg(feature = "compression-gzip")]
use flate2::write::GzEncoder;
use thiserror::Error;

use crate::adapters::{
    BrotliCompressionOptions, CompressionConfig, GzipCompressionOptions, ZstdCompressionOptions,
};

#[cfg(feature = "compression-brotli")]
const BROTLI_BUFFER_SIZE: usize = 4096;

pub(crate) struct CompressedBytes {
    pub(crate) codec: CompressionCodec,
    pub(crate) bytes: Vec<u8>,
}

#[derive(Debug, Error)]
#[error("{message}")]
pub(crate) struct CompressionError {
    message: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CompressionCodec {
    Gzip,
    Brotli,
    Zstd,
}

pub(crate) fn compress_bytes(
    bytes: &[u8],
    compression: CompressionConfig,
) -> Result<Option<CompressedBytes>, CompressionError> {
    match compression {
        CompressionConfig::Disabled => Ok(None),
        CompressionConfig::Gzip(options) => {
            validate_gzip_options(options)
                .map_err(|reason| invalid_option_error("gzip", reason))?;
            compress_gzip_bytes(bytes, options).map(|bytes| {
                Some(CompressedBytes {
                    codec: CompressionCodec::Gzip,
                    bytes,
                })
            })
        }
        CompressionConfig::Brotli(options) => {
            validate_brotli_quality(options.quality)
                .map_err(|reason| invalid_option_error("Brotli", reason))?;
            validate_brotli_window_size(options.window_size)
                .map_err(|reason| invalid_option_error("Brotli", reason))?;
            compress_brotli_bytes(bytes, options).map(|bytes| {
                Some(CompressedBytes {
                    codec: CompressionCodec::Brotli,
                    bytes,
                })
            })
        }
        CompressionConfig::Zstd(options) => {
            validate_zstd_level(options.level)
                .map_err(|reason| invalid_option_error("zstd", reason))?;
            compress_zstd_bytes(bytes, options).map(|bytes| {
                Some(CompressedBytes {
                    codec: CompressionCodec::Zstd,
                    bytes,
                })
            })
        }
    }
}

pub(crate) fn decompress_bytes(
    bytes: &[u8],
    codec: CompressionCodec,
) -> Result<Vec<u8>, CompressionError> {
    match codec {
        CompressionCodec::Gzip => decode_gzip_bytes(bytes),
        CompressionCodec::Brotli => decode_brotli_bytes(bytes),
        CompressionCodec::Zstd => decode_zstd_bytes(bytes),
    }
}

pub(crate) fn decompress_bytes_with_limit(
    bytes: &[u8],
    codec: CompressionCodec,
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, CompressionError> {
    match codec {
        CompressionCodec::Gzip => decode_gzip_bytes_with_limit(bytes, max_bytes),
        CompressionCodec::Brotli => decode_brotli_bytes_with_limit(bytes, max_bytes),
        CompressionCodec::Zstd => decode_zstd_bytes_with_limit(bytes, max_bytes),
    }
}

pub(crate) fn validate_gzip_options(options: GzipCompressionOptions) -> Result<(), &'static str> {
    if options.level > 9 {
        return Err("must be between 0 and 9");
    }

    Ok(())
}

pub(crate) fn validate_brotli_quality(quality: u32) -> Result<(), &'static str> {
    if quality > 11 {
        return Err("must be between 0 and 11");
    }

    Ok(())
}

pub(crate) fn validate_brotli_window_size(window_size: u32) -> Result<(), &'static str> {
    if !(10..=24).contains(&window_size) {
        return Err("must be between 10 and 24");
    }

    Ok(())
}

pub(crate) fn validate_zstd_level(level: i32) -> Result<(), &'static str> {
    if !(-7..=22).contains(&level) {
        return Err("must be between -7 and 22");
    }

    Ok(())
}

#[cfg(feature = "compression-gzip")]
fn compress_gzip_bytes(
    bytes: &[u8],
    options: GzipCompressionOptions,
) -> Result<Vec<u8>, CompressionError> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::new(options.level));
    encoder
        .write_all(bytes)
        .map_err(|error| codec_error("write gzip", error))?;
    encoder
        .finish()
        .map_err(|error| codec_error("finish gzip compression", error))
}

#[cfg(not(feature = "compression-gzip"))]
fn compress_gzip_bytes(
    _bytes: &[u8],
    _options: GzipCompressionOptions,
) -> Result<Vec<u8>, CompressionError> {
    Err(missing_feature_error("gzip", "compression-gzip"))
}

#[cfg(feature = "compression-gzip")]
fn decode_gzip_bytes(bytes: &[u8]) -> Result<Vec<u8>, CompressionError> {
    let mut decoder = GzDecoder::new(bytes);
    let mut decoded = Vec::new();
    decoder
        .read_to_end(&mut decoded)
        .map_err(|error| codec_error("read gzip", error))?;
    Ok(decoded)
}

#[cfg(feature = "compression-gzip")]
fn decode_gzip_bytes_with_limit(
    bytes: &[u8],
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, CompressionError> {
    read_to_end_with_limit(GzDecoder::new(bytes), max_bytes, "read gzip")
}

#[cfg(not(feature = "compression-gzip"))]
fn decode_gzip_bytes(_bytes: &[u8]) -> Result<Vec<u8>, CompressionError> {
    Err(missing_feature_error("gzip", "compression-gzip"))
}

#[cfg(not(feature = "compression-gzip"))]
fn decode_gzip_bytes_with_limit(
    _bytes: &[u8],
    _max_bytes: usize,
) -> Result<Option<Vec<u8>>, CompressionError> {
    Err(missing_feature_error("gzip", "compression-gzip"))
}

#[cfg(feature = "compression-brotli")]
fn compress_brotli_bytes(
    bytes: &[u8],
    options: BrotliCompressionOptions,
) -> Result<Vec<u8>, CompressionError> {
    let mut compressed = Vec::new();
    {
        let mut encoder = brotli::CompressorWriter::new(
            &mut compressed,
            BROTLI_BUFFER_SIZE,
            options.quality,
            options.window_size,
        );
        encoder
            .write_all(bytes)
            .map_err(|error| codec_error("write Brotli", error))?;
        encoder
            .flush()
            .map_err(|error| codec_error("finish Brotli compression", error))?;
    }
    Ok(compressed)
}

#[cfg(not(feature = "compression-brotli"))]
fn compress_brotli_bytes(
    _bytes: &[u8],
    _options: BrotliCompressionOptions,
) -> Result<Vec<u8>, CompressionError> {
    Err(missing_feature_error("Brotli", "compression-brotli"))
}

#[cfg(feature = "compression-brotli")]
fn decode_brotli_bytes(bytes: &[u8]) -> Result<Vec<u8>, CompressionError> {
    let mut decoder = brotli::Decompressor::new(bytes, BROTLI_BUFFER_SIZE);
    let mut decoded = Vec::new();
    decoder
        .read_to_end(&mut decoded)
        .map_err(|error| codec_error("read Brotli", error))?;
    Ok(decoded)
}

#[cfg(feature = "compression-brotli")]
fn decode_brotli_bytes_with_limit(
    bytes: &[u8],
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, CompressionError> {
    read_to_end_with_limit(
        brotli::Decompressor::new(bytes, BROTLI_BUFFER_SIZE),
        max_bytes,
        "read Brotli",
    )
}

#[cfg(not(feature = "compression-brotli"))]
fn decode_brotli_bytes(_bytes: &[u8]) -> Result<Vec<u8>, CompressionError> {
    Err(missing_feature_error("Brotli", "compression-brotli"))
}

#[cfg(not(feature = "compression-brotli"))]
fn decode_brotli_bytes_with_limit(
    _bytes: &[u8],
    _max_bytes: usize,
) -> Result<Option<Vec<u8>>, CompressionError> {
    Err(missing_feature_error("Brotli", "compression-brotli"))
}

#[cfg(feature = "compression-zstd")]
fn compress_zstd_bytes(
    bytes: &[u8],
    options: ZstdCompressionOptions,
) -> Result<Vec<u8>, CompressionError> {
    let mut encoder = zstd::stream::Encoder::new(Vec::new(), options.level)
        .map_err(|error| codec_error("start zstd compression", error))?;
    encoder
        .include_checksum(options.include_checksum)
        .map_err(|error| codec_error("configure zstd compression", error))?;
    encoder
        .write_all(bytes)
        .map_err(|error| codec_error("write zstd", error))?;
    encoder
        .finish()
        .map_err(|error| codec_error("finish zstd compression", error))
}

#[cfg(not(feature = "compression-zstd"))]
fn compress_zstd_bytes(
    _bytes: &[u8],
    _options: ZstdCompressionOptions,
) -> Result<Vec<u8>, CompressionError> {
    Err(missing_feature_error("zstd", "compression-zstd"))
}

#[cfg(feature = "compression-zstd")]
fn decode_zstd_bytes(bytes: &[u8]) -> Result<Vec<u8>, CompressionError> {
    zstd::stream::decode_all(bytes).map_err(|error| codec_error("read zstd", error))
}

#[cfg(feature = "compression-zstd")]
fn decode_zstd_bytes_with_limit(
    bytes: &[u8],
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, CompressionError> {
    let decoder = zstd::stream::read::Decoder::new(bytes)
        .map_err(|error| codec_error("start zstd decompression", error))?;
    read_to_end_with_limit(decoder, max_bytes, "read zstd")
}

#[cfg(not(feature = "compression-zstd"))]
fn decode_zstd_bytes(_bytes: &[u8]) -> Result<Vec<u8>, CompressionError> {
    Err(missing_feature_error("zstd", "compression-zstd"))
}

#[cfg(not(feature = "compression-zstd"))]
fn decode_zstd_bytes_with_limit(
    _bytes: &[u8],
    _max_bytes: usize,
) -> Result<Option<Vec<u8>>, CompressionError> {
    Err(missing_feature_error("zstd", "compression-zstd"))
}

#[cfg(any(
    feature = "compression-brotli",
    feature = "compression-gzip",
    feature = "compression-zstd"
))]
fn read_to_end_with_limit(
    reader: impl Read,
    max_bytes: usize,
    context: &'static str,
) -> Result<Option<Vec<u8>>, CompressionError> {
    let read_limit = match max_bytes.checked_add(1) {
        Some(read_limit) => read_limit,
        None => {
            let mut decoded = Vec::new();
            let mut reader = reader;
            reader
                .read_to_end(&mut decoded)
                .map_err(|error| codec_error(context, error))?;
            return Ok(Some(decoded));
        }
    };

    let mut decoded = Vec::new();
    let mut reader = reader.take(read_limit as u64);
    reader
        .read_to_end(&mut decoded)
        .map_err(|error| codec_error(context, error))?;
    if decoded.len() > max_bytes {
        return Ok(None);
    }

    Ok(Some(decoded))
}

fn invalid_option_error(algorithm: &'static str, reason: &'static str) -> CompressionError {
    CompressionError {
        message: format!("{algorithm} compression option {reason}"),
    }
}

#[cfg(any(
    not(feature = "compression-gzip"),
    not(feature = "compression-brotli"),
    not(feature = "compression-zstd")
))]
fn missing_feature_error(algorithm: &'static str, feature: &'static str) -> CompressionError {
    CompressionError {
        message: format!("{algorithm} compression requires the `{feature}` Cargo feature"),
    }
}

#[cfg(any(
    feature = "compression-gzip",
    feature = "compression-brotli",
    feature = "compression-zstd"
))]
fn codec_error(context: &'static str, error: impl std::fmt::Display) -> CompressionError {
    CompressionError {
        message: format!("failed to {context} data: {error}"),
    }
}
