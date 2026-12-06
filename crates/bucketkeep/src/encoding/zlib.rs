//! zlib (RFC 1950) compression over `miniz_oxide`, with a cap on what decompression may produce.

use crate::{Error, Result};

/// Compression level: 6 is zlib's default, a good balance for JSON.
const LEVEL: u8 = 6;

/// Compress `data` into a zlib stream.
pub fn compress(data: &[u8]) -> Vec<u8> {
    miniz_oxide::deflate::compress_to_vec_zlib(data, LEVEL)
}

/// Decompress a zlib stream, refusing to produce more than `limit` bytes (a corrupt or hostile
/// stream could otherwise expand without bound).
pub fn decompress(data: &[u8], limit: usize) -> Result<Vec<u8>> {
    miniz_oxide::inflate::decompress_to_vec_zlib_with_limit(data, limit)
        .map_err(|e| Error::parse("zlib stream", format!("{:?}", e.status)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_when_data_is_compressible() {
        // Arrange
        let data = br#"{"path":"photo/a/develop","size":12}"#.repeat(200);
        // Act
        let packed = compress(&data);
        let back = decompress(&packed, data.len()).unwrap();
        // Assert
        assert!(packed.len() < data.len() / 10);
        assert_eq!(back, data);
    }

    #[test]
    fn refuses_output_when_it_would_exceed_the_limit() {
        // Arrange
        let packed = compress(&[b'x'; 10_000]);
        // Act
        let out = decompress(&packed, 9_999);
        // Assert
        assert!(out.is_err());
    }

    #[test]
    fn fails_when_stream_is_not_zlib() {
        // Arrange / Act
        let out = decompress(b"{\"not\":\"zlib\"}", 1024);
        // Assert
        assert!(out.is_err());
    }
}
