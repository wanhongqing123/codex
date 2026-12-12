use crate::adapters::CompressionConfig;
use crate::error::StatsigError;
use crate::internal::compression::{
    CompressionCodec, compress_bytes, decompress_bytes, decompress_bytes_with_limit,
};

const COMPRESSED_CACHE_HEADER: &[u8; 8] = b"STSCMP01";
const GZIP_MAGIC_BYTES: [u8; 2] = [0x1f, 0x8b];

pub(crate) fn encode_cache_bytes(
    namespace: &str,
    cache_key: &str,
    bytes: &[u8],
    compression: CompressionConfig,
) -> Result<Vec<u8>, StatsigError> {
    if !should_encode_namespace(namespace) {
        return Ok(bytes.to_vec());
    }

    let compressed = compress_bytes(bytes, compression).map_err(|error| {
        StatsigError::Cache(format!(
            "failed to compress cache entry {namespace}:{cache_key}: {error}"
        ))
    })?;
    if let Some(compressed) = compressed {
        return Ok(encoded_compressed_bytes(
            cache_codec_id(compressed.codec),
            compressed.bytes,
        ));
    }

    Ok(bytes.to_vec())
}

pub(crate) fn decode_cache_bytes(
    namespace: &str,
    cache_key: &str,
    bytes: Vec<u8>,
) -> Result<Vec<u8>, StatsigError> {
    if !should_encode_namespace(namespace) {
        return Ok(bytes);
    }

    if bytes.starts_with(COMPRESSED_CACHE_HEADER) {
        if bytes.len() == COMPRESSED_CACHE_HEADER.len() {
            return Err(StatsigError::Cache(format!(
                "failed to decompress cache entry {namespace}:{cache_key}: missing compression codec"
            )));
        }

        let codec_id = bytes[COMPRESSED_CACHE_HEADER.len()];
        let payload = &bytes[COMPRESSED_CACHE_HEADER.len() + 1..];
        let Some(codec) = cache_codec_from_id(codec_id) else {
            return Err(StatsigError::Cache(format!(
                "failed to decompress cache entry {namespace}:{cache_key}: unknown compression codec {codec_id}"
            )));
        };

        return decompress_bytes(payload, codec).map_err(|error| {
            StatsigError::Cache(format!(
                "failed to decompress cache entry {namespace}:{cache_key}: {error}"
            ))
        });
    }

    if looks_like_gzip(&bytes) {
        return decompress_bytes(&bytes, CompressionCodec::Gzip).map_err(|error| {
            StatsigError::Cache(format!(
                "failed to decompress cache entry {namespace}:{cache_key}: {error}"
            ))
        });
    }

    Ok(bytes)
}

pub(crate) enum CacheDecodeResult {
    Bytes(Vec<u8>),
    TooLarge,
}

pub(crate) fn decode_cache_bytes_with_limit(
    namespace: &str,
    cache_key: &str,
    bytes: Vec<u8>,
    max_bytes: usize,
) -> Result<CacheDecodeResult, StatsigError> {
    if !should_encode_namespace(namespace) {
        return Ok(bytes_with_limit(bytes, max_bytes));
    }

    if bytes.starts_with(COMPRESSED_CACHE_HEADER) {
        if bytes.len() == COMPRESSED_CACHE_HEADER.len() {
            return Err(StatsigError::Cache(format!(
                "failed to decompress cache entry {namespace}:{cache_key}: missing compression codec"
            )));
        }

        let codec_id = bytes[COMPRESSED_CACHE_HEADER.len()];
        let payload = &bytes[COMPRESSED_CACHE_HEADER.len() + 1..];
        let Some(codec) = cache_codec_from_id(codec_id) else {
            return Err(StatsigError::Cache(format!(
                "failed to decompress cache entry {namespace}:{cache_key}: unknown compression codec {codec_id}"
            )));
        };

        return decompress_cache_bytes_with_limit(namespace, cache_key, payload, codec, max_bytes);
    }

    if looks_like_gzip(&bytes) {
        return decompress_cache_bytes_with_limit(
            namespace,
            cache_key,
            &bytes,
            CompressionCodec::Gzip,
            max_bytes,
        );
    }

    Ok(bytes_with_limit(bytes, max_bytes))
}

fn should_encode_namespace(namespace: &str) -> bool {
    matches!(namespace, "event" | "evaluation")
}

fn decompress_cache_bytes_with_limit(
    namespace: &str,
    cache_key: &str,
    bytes: &[u8],
    codec: CompressionCodec,
    max_bytes: usize,
) -> Result<CacheDecodeResult, StatsigError> {
    match decompress_bytes_with_limit(bytes, codec, max_bytes).map_err(|error| {
        StatsigError::Cache(format!(
            "failed to decompress cache entry {namespace}:{cache_key}: {error}"
        ))
    })? {
        Some(bytes) => Ok(CacheDecodeResult::Bytes(bytes)),
        None => Ok(CacheDecodeResult::TooLarge),
    }
}

fn bytes_with_limit(bytes: Vec<u8>, max_bytes: usize) -> CacheDecodeResult {
    if bytes.len() > max_bytes {
        return CacheDecodeResult::TooLarge;
    }

    CacheDecodeResult::Bytes(bytes)
}

fn encoded_compressed_bytes(codec: u8, bytes: Vec<u8>) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(COMPRESSED_CACHE_HEADER.len() + 1 + bytes.len());
    encoded.extend_from_slice(COMPRESSED_CACHE_HEADER);
    encoded.push(codec);
    encoded.extend_from_slice(&bytes);
    encoded
}

fn cache_codec_id(codec: CompressionCodec) -> u8 {
    match codec {
        CompressionCodec::Gzip => 1,
        CompressionCodec::Brotli => 2,
        CompressionCodec::Zstd => 3,
    }
}

fn cache_codec_from_id(codec_id: u8) -> Option<CompressionCodec> {
    match codec_id {
        1 => Some(CompressionCodec::Gzip),
        2 => Some(CompressionCodec::Brotli),
        3 => Some(CompressionCodec::Zstd),
        _ => None,
    }
}

fn looks_like_gzip(bytes: &[u8]) -> bool {
    bytes.starts_with(&GZIP_MAGIC_BYTES)
}
