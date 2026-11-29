//! Content-defined chunking (FastCDC with normalized chunking): boundaries depend on content,
//! so an insertion only changes the chunks around it and the rest dedupe.

use std::io::Read;
use std::ops::Range;

use crate::rand::SplitMix64;
use crate::{Error, Result};

/// Chunk size bounds, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkParams {
    /// No cut before this many bytes.
    pub min: usize,
    /// Target mean.
    pub avg: usize,
    /// Always cut by this many bytes.
    pub max: usize,
}

impl Default for ChunkParams {
    fn default() -> Self {
        Self {
            min: 256 * 1024,
            avg: 1024 * 1024,
            max: 4 * 1024 * 1024,
        }
    }
}

/// Seed of the gear table: `b"bucketkp"` read big-endian. Changing it changes every boundary.
pub const GEAR_SEED: u64 = 0x6275_636b_6574_6b70;

const fn gear_table() -> [u64; 256] {
    let mut g = SplitMix64::new(GEAR_SEED);
    let mut t = [0u64; 256];
    let mut i = 0;
    while i < 256 {
        t[i] = g.next_u64();
        i += 1;
    }
    t
}

const GEAR: [u64; 256] = gear_table();

/// A mask of the top `bits` bits (the gear hash's best-mixed bits).
fn top_bits(bits: u32) -> u64 {
    if bits == 0 {
        0
    } else {
        u64::MAX << (64 - bits.min(64))
    }
}

impl ChunkParams {
    fn validate(self) -> Result<()> {
        if self.min < 64 || self.min > self.avg || self.avg > self.max || self.max > 1 << 30 {
            return Err(Error::invalid(
                "chunk params",
                "need 64 <= min <= avg <= max <= 1 GiB",
            ));
        }
        Ok(())
    }
}

fn cut(data: &[u8], p: ChunkParams, strict: u64, loose: u64) -> usize {
    let n = data.len();
    if n <= p.min {
        return n;
    }
    let normal = p.avg.min(n);
    let end = p.max.min(n);
    let mut h: u64 = 0;
    let mut i = p.min;
    while i < normal {
        h = (h << 1).wrapping_add(GEAR[usize::from(data[i])]);
        if h & strict == 0 {
            return i + 1;
        }
        i += 1;
    }
    while i < end {
        h = (h << 1).wrapping_add(GEAR[usize::from(data[i])]);
        if h & loose == 0 {
            return i + 1;
        }
        i += 1;
    }
    end
}

/// Split `data` into content-defined chunks. The ranges are contiguous and cover `data`.
pub fn chunks(data: &[u8], p: ChunkParams) -> Result<Vec<Range<usize>>> {
    p.validate()?;
    let bits = p.avg.ilog2();
    let (strict, loose) = (top_bits(bits + 1), top_bits(bits.saturating_sub(1)));
    let mut out = Vec::new();
    let mut start = 0;
    while start < data.len() {
        let len = cut(&data[start..], p, strict, loose);
        out.push(start..start + len);
        start += len;
    }
    Ok(out)
}

/// Split the next `len` bytes of `reader` into the same chunks [`chunks`] gives for them, and
/// hand each to `f` as soon as its boundary is known. Only one chunk (at most `p.max` bytes) is
/// held at a time, so memory stays bounded however long the stream is, and the reader is never
/// asked for more than `p.max` bytes ahead of the last chunk handed over.
///
/// Fails with [`Error::InvalidInput`] if the reader ends before `len` bytes; any bytes it has
/// beyond `len` are left unread. An error from `f` ends the walk.
pub fn for_each_chunk(
    reader: &mut dyn Read,
    len: u64,
    p: ChunkParams,
    mut f: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    p.validate()?;
    let bits = p.avg.ilog2();
    let (strict, loose) = (top_bits(bits + 1), top_bits(bits.saturating_sub(1)));
    let mut buf: Vec<u8> = Vec::new();
    let mut unread = len;
    loop {
        // Fill to `max` (or to the end of the stream): the cut point then depends only on bytes
        // a whole-slice split would also see.
        while buf.len() < p.max && unread > 0 {
            let want = usize::try_from(unread)
                .unwrap_or(usize::MAX)
                .min(p.max - buf.len());
            let at = buf.len();
            buf.resize(at + want, 0);
            let n = loop {
                match reader.read(&mut buf[at..]) {
                    Ok(n) => break n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(e) => return Err(Error::Io(format!("reading content: {e}"))),
                }
            };
            buf.truncate(at + n);
            if n == 0 {
                return Err(Error::invalid(
                    "reader",
                    format!("ended {unread} bytes before the length it was given"),
                ));
            }
            unread -= n as u64;
        }
        if buf.is_empty() {
            return Ok(());
        }
        let n = cut(&buf, p, strict, loose);
        f(&buf[..n])?;
        buf.drain(..n);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(len: usize, seed: u64) -> Vec<u8> {
        let mut g = crate::rand::SplitMix64::new(seed);
        (0..len).map(|_| g.next_u64() as u8).collect()
    }

    fn small() -> ChunkParams {
        ChunkParams {
            min: 1024,
            avg: 4096,
            max: 16_384,
        }
    }

    #[test]
    fn covers_input_exactly_when_chunked() {
        // Arrange
        let d = data(300_000, 1);
        // Act
        let cs = chunks(&d, small()).unwrap();
        // Assert
        assert_eq!(cs.first().unwrap().start, 0);
        assert_eq!(cs.last().unwrap().end, d.len());
        assert!(cs.windows(2).all(|w| w[0].end == w[1].start));
    }

    #[test]
    fn respects_bounds_when_chunking() {
        // Arrange
        let d = data(300_000, 2);
        let p = small();
        // Act
        let cs = chunks(&d, p).unwrap();
        // Assert
        let (last, rest) = cs.split_last().unwrap();
        assert!(rest.iter().all(|c| c.len() >= p.min && c.len() <= p.max));
        assert!(last.len() <= p.max);
        let mean = d.len() / cs.len();
        assert!(mean > p.avg / 2 && mean < p.avg * 2, "mean chunk {mean}");
    }

    #[test]
    fn cuts_at_max_when_content_is_uniform() {
        // Arrange
        let d = vec![0u8; 50_000];
        // Act
        let cs = chunks(&d, small()).unwrap();
        // Assert
        assert!(cs.iter().rev().skip(1).all(|c| c.len() == 16_384));
    }

    #[test]
    fn repeats_boundaries_when_input_is_the_same() {
        // Arrange
        let d = data(200_000, 3);
        // Act
        let a = chunks(&d, small()).unwrap();
        let b = chunks(&d, small()).unwrap();
        // Assert
        assert_eq!(a, b);
    }

    #[test]
    fn shares_most_chunks_when_bytes_are_inserted_at_the_front() {
        // Arrange
        let d = data(400_000, 4);
        let mut shifted = b"a few inserted bytes".to_vec();
        shifted.extend_from_slice(&d);
        // Act
        let hashes = |buf: &[u8]| -> std::collections::BTreeSet<[u8; 32]> {
            chunks(buf, small())
                .unwrap()
                .into_iter()
                .map(|r| crate::crypto::sha256(&buf[r]))
                .collect()
        };
        let (a, b) = (hashes(&d), hashes(&shifted));
        // Assert
        let shared = a.intersection(&b).count();
        assert!(shared * 100 >= a.len() * 80, "{shared} of {}", a.len());
    }

    #[test]
    fn returns_single_chunk_when_input_is_below_min() {
        // Arrange
        let d = data(100, 5);
        // Act
        let cs = chunks(&d, small()).unwrap();
        // Assert
        assert_eq!(cs, vec![0..100]);
        assert!(chunks(&[], small()).unwrap().is_empty());
    }

    #[test]
    fn rejects_params_when_bounds_are_out_of_order() {
        // Arrange
        let bad = [
            ChunkParams {
                min: 0,
                avg: 4096,
                max: 16_384,
            },
            ChunkParams {
                min: 8192,
                avg: 4096,
                max: 16_384,
            },
            ChunkParams {
                min: 1024,
                avg: 4096,
                max: 2048,
            },
        ];
        // Act / Assert
        for p in bad {
            assert!(chunks(b"x", p).is_err(), "{p:?}");
        }
    }

    #[test]
    fn uses_spec_defaults_when_params_are_default() {
        // Arrange / Act
        let p = ChunkParams::default();
        // Assert
        assert_eq!(
            (p.min, p.avg, p.max),
            (256 * 1024, 1024 * 1024, 4 * 1024 * 1024)
        );
    }

    #[test]
    fn matches_whole_slice_split_when_streamed() {
        // Arrange
        let d = data(300_000, 9);
        let want: Vec<&[u8]> = chunks(&d, small())
            .unwrap()
            .into_iter()
            .map(|r| &d[r])
            .collect();
        let mut got: Vec<Vec<u8>> = Vec::new();
        // Act
        for_each_chunk(&mut &d[..], d.len() as u64, small(), |c| {
            got.push(c.to_vec());
            Ok(())
        })
        .unwrap();
        // Assert
        assert_eq!(got, want);
    }

    #[test]
    fn fails_when_reader_ends_before_len() {
        // Arrange
        let d = data(5_000, 3);
        // Act
        let out = for_each_chunk(&mut &d[..], 6_000, small(), |_| Ok(()));
        // Assert
        assert!(matches!(out, Err(Error::InvalidInput { .. })));
    }

    #[test]
    fn leaves_extra_bytes_unread_when_reader_is_longer_than_len() {
        // Arrange
        let d = data(5_000, 4);
        let mut reader = &d[..];
        let mut total = 0;
        // Act
        for_each_chunk(&mut reader, 3_000, small(), |c| {
            total += c.len();
            Ok(())
        })
        .unwrap();
        // Assert
        assert_eq!(total, 3_000);
        assert_eq!(reader.len(), 2_000);
    }

    #[test]
    fn yields_nothing_when_len_is_zero() {
        // Arrange
        let mut calls = 0;
        // Act
        for_each_chunk(&mut std::io::empty(), 0, small(), |_| {
            calls += 1;
            Ok(())
        })
        .unwrap();
        // Assert
        assert_eq!(calls, 0);
    }
}
