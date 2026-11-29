//! ChaCha20-Poly1305 AEAD (RFC 8439).

use super::ct::ct_eq;
use crate::{Error, Result};

fn quarter_round(s: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    s[a] = s[a].wrapping_add(s[b]);
    s[d] = (s[d] ^ s[a]).rotate_left(16);
    s[c] = s[c].wrapping_add(s[d]);
    s[b] = (s[b] ^ s[c]).rotate_left(12);
    s[a] = s[a].wrapping_add(s[b]);
    s[d] = (s[d] ^ s[a]).rotate_left(8);
    s[c] = s[c].wrapping_add(s[d]);
    s[b] = (s[b] ^ s[c]).rotate_left(7);
}

fn block(key: &[u8; 32], counter: u32, nonce: &[u8; 12]) -> [u8; 64] {
    let mut init = [0u32; 16];
    init[0] = 0x61707865;
    init[1] = 0x3320646e;
    init[2] = 0x79622d32;
    init[3] = 0x6b206574;
    for (i, w) in key.chunks_exact(4).enumerate() {
        init[4 + i] = u32::from_le_bytes([w[0], w[1], w[2], w[3]]);
    }
    init[12] = counter;
    for (i, w) in nonce.chunks_exact(4).enumerate() {
        init[13 + i] = u32::from_le_bytes([w[0], w[1], w[2], w[3]]);
    }
    let mut s = init;
    for _ in 0..10 {
        quarter_round(&mut s, 0, 4, 8, 12);
        quarter_round(&mut s, 1, 5, 9, 13);
        quarter_round(&mut s, 2, 6, 10, 14);
        quarter_round(&mut s, 3, 7, 11, 15);
        quarter_round(&mut s, 0, 5, 10, 15);
        quarter_round(&mut s, 1, 6, 11, 12);
        quarter_round(&mut s, 2, 7, 8, 13);
        quarter_round(&mut s, 3, 4, 9, 14);
    }
    let mut out = [0u8; 64];
    for (i, chunk) in out.chunks_exact_mut(4).enumerate() {
        chunk.copy_from_slice(&s[i].wrapping_add(init[i]).to_le_bytes());
    }
    out
}

/// XOR `data` in place with the ChaCha20 keystream starting at block `counter`.
fn xor_keystream(key: &[u8; 32], mut counter: u32, nonce: &[u8; 12], data: &mut [u8]) {
    for chunk in data.chunks_mut(64) {
        let ks = block(key, counter, nonce);
        for (d, k) in chunk.iter_mut().zip(ks) {
            *d ^= k;
        }
        counter = counter.wrapping_add(1);
    }
}

/// Poly1305 one-time authenticator (RFC 8439 §2.5), 26-bit limb arithmetic.
pub(crate) fn poly1305(key: &[u8; 32], msg: &[u8]) -> [u8; 16] {
    let le = |b: &[u8]| u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
    let r0 = le(&key[0..4]) & 0x3ffffff;
    let r1 = (le(&key[3..7]) >> 2) & 0x3ffff03;
    let r2 = (le(&key[6..10]) >> 4) & 0x3ffc0ff;
    let r3 = (le(&key[9..13]) >> 6) & 0x3f03fff;
    let r4 = (le(&key[12..16]) >> 8) & 0x00fffff;
    let (s1, s2, s3, s4) = (r1 * 5, r2 * 5, r3 * 5, r4 * 5);
    let (mut h0, mut h1, mut h2, mut h3, mut h4) = (0u32, 0u32, 0u32, 0u32, 0u32);

    for chunk in msg.chunks(16) {
        let mut block = [0u8; 17];
        block[..chunk.len()].copy_from_slice(chunk);
        block[chunk.len()] = 1;
        let hibit = u32::from(block[16]) << 24;
        h0 = h0.wrapping_add(le(&block[0..4]) & 0x3ffffff);
        h1 = h1.wrapping_add((le(&block[3..7]) >> 2) & 0x3ffffff);
        h2 = h2.wrapping_add((le(&block[6..10]) >> 4) & 0x3ffffff);
        h3 = h3.wrapping_add((le(&block[9..13]) >> 6) & 0x3ffffff);
        h4 = h4.wrapping_add((le(&block[12..16]) >> 8) | hibit);

        let m = |a: u32, b: u32| u64::from(a) * u64::from(b);
        let d0 = m(h0, r0) + m(h1, s4) + m(h2, s3) + m(h3, s2) + m(h4, s1);
        let mut d1 = m(h0, r1) + m(h1, r0) + m(h2, s4) + m(h3, s3) + m(h4, s2);
        let mut d2 = m(h0, r2) + m(h1, r1) + m(h2, r0) + m(h3, s4) + m(h4, s3);
        let mut d3 = m(h0, r3) + m(h1, r2) + m(h2, r1) + m(h3, r0) + m(h4, s4);
        let mut d4 = m(h0, r4) + m(h1, r3) + m(h2, r2) + m(h3, r1) + m(h4, r0);

        let mut c = (d0 >> 26) as u32;
        h0 = (d0 as u32) & 0x3ffffff;
        d1 += u64::from(c);
        c = (d1 >> 26) as u32;
        h1 = (d1 as u32) & 0x3ffffff;
        d2 += u64::from(c);
        c = (d2 >> 26) as u32;
        h2 = (d2 as u32) & 0x3ffffff;
        d3 += u64::from(c);
        c = (d3 >> 26) as u32;
        h3 = (d3 as u32) & 0x3ffffff;
        d4 += u64::from(c);
        c = (d4 >> 26) as u32;
        h4 = (d4 as u32) & 0x3ffffff;
        h0 = h0.wrapping_add(c * 5);
        c = h0 >> 26;
        h0 &= 0x3ffffff;
        h1 = h1.wrapping_add(c);
    }

    // Full carry, then compute h - p and select in constant time.
    let mut c = h1 >> 26;
    h1 &= 0x3ffffff;
    h2 = h2.wrapping_add(c);
    c = h2 >> 26;
    h2 &= 0x3ffffff;
    h3 = h3.wrapping_add(c);
    c = h3 >> 26;
    h3 &= 0x3ffffff;
    h4 = h4.wrapping_add(c);
    c = h4 >> 26;
    h4 &= 0x3ffffff;
    h0 = h0.wrapping_add(c * 5);
    c = h0 >> 26;
    h0 &= 0x3ffffff;
    h1 = h1.wrapping_add(c);

    let mut g0 = h0.wrapping_add(5);
    c = g0 >> 26;
    g0 &= 0x3ffffff;
    let mut g1 = h1.wrapping_add(c);
    c = g1 >> 26;
    g1 &= 0x3ffffff;
    let mut g2 = h2.wrapping_add(c);
    c = g2 >> 26;
    g2 &= 0x3ffffff;
    let mut g3 = h3.wrapping_add(c);
    c = g3 >> 26;
    g3 &= 0x3ffffff;
    let g4 = h4.wrapping_add(c).wrapping_sub(1 << 26);

    let mask = (g4 >> 31).wrapping_sub(1); // all ones when h >= p
    let keep = !mask;
    h0 = (h0 & keep) | (g0 & mask);
    h1 = (h1 & keep) | (g1 & mask);
    h2 = (h2 & keep) | (g2 & mask);
    h3 = (h3 & keep) | (g3 & mask);
    h4 = (h4 & keep) | (g4 & mask);

    let f0 = u64::from(h0 | (h1 << 26)) + u64::from(le(&key[16..20]));
    let f1 = u64::from((h1 >> 6) | (h2 << 20)) + u64::from(le(&key[20..24])) + (f0 >> 32);
    let f2 = u64::from((h2 >> 12) | (h3 << 14)) + u64::from(le(&key[24..28])) + (f1 >> 32);
    let f3 = u64::from((h3 >> 18) | (h4 << 8)) + u64::from(le(&key[28..32])) + (f2 >> 32);

    let mut tag = [0u8; 16];
    tag[0..4].copy_from_slice(&(f0 as u32).to_le_bytes());
    tag[4..8].copy_from_slice(&(f1 as u32).to_le_bytes());
    tag[8..12].copy_from_slice(&(f2 as u32).to_le_bytes());
    tag[12..16].copy_from_slice(&(f3 as u32).to_le_bytes());
    tag
}

fn tag_for(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], ciphertext: &[u8]) -> [u8; 16] {
    let otk_block = block(key, 0, nonce);
    let mut otk = [0u8; 32];
    otk.copy_from_slice(&otk_block[..32]);
    let pad = |n: usize| (16 - n % 16) % 16;
    let mut mac_data = Vec::with_capacity(aad.len() + ciphertext.len() + 48);
    mac_data.extend_from_slice(aad);
    mac_data.resize(mac_data.len() + pad(aad.len()), 0);
    mac_data.extend_from_slice(ciphertext);
    mac_data.resize(mac_data.len() + pad(ciphertext.len()), 0);
    mac_data.extend_from_slice(&(aad.len() as u64).to_le_bytes());
    mac_data.extend_from_slice(&(ciphertext.len() as u64).to_le_bytes());
    let tag = poly1305(&otk, &mac_data);
    otk.fill(0);
    tag
}

/// Encrypt and authenticate. Returns `ciphertext ‖ 16-byte tag`.
///
/// A (key, nonce) pair must never seal two different plaintexts; callers derive the nonce from
/// a unique write id (see `sync::envelope`).
pub fn seal(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], plaintext: &[u8]) -> Vec<u8> {
    let mut out = plaintext.to_vec();
    xor_keystream(key, 1, nonce, &mut out);
    let tag = tag_for(key, nonce, aad, &out);
    out.extend_from_slice(&tag);
    out
}

/// Verify and decrypt `ciphertext ‖ tag`. The tag is checked before any plaintext is produced.
pub fn open(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], sealed: &[u8]) -> Result<Vec<u8>> {
    if sealed.len() < 16 {
        return Err(Error::Crypto("ciphertext shorter than its tag"));
    }
    let (ciphertext, tag) = sealed.split_at(sealed.len() - 16);
    let expected = tag_for(key, nonce, aad, ciphertext);
    if !ct_eq(&expected, tag) {
        return Err(Error::Crypto("authentication tag mismatch"));
    }
    let mut out = ciphertext.to_vec();
    xor_keystream(key, 1, nonce, &mut out);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::{hex, unhex};

    const PLAINTEXT: &[u8] = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";

    fn key() -> [u8; 32] {
        let mut k = [0u8; 32];
        for (i, b) in k.iter_mut().enumerate() {
            *b = 0x80 + i as u8;
        }
        k
    }

    fn nonce() -> [u8; 12] {
        let mut n = [0u8; 12];
        n.copy_from_slice(&unhex("070000004041424344454647"));
        n
    }

    #[test]
    fn matches_rfc8439_vector_when_sealing() {
        // Arrange
        let aad = unhex("50515253c0c1c2c3c4c5c6c7");
        // Act
        let sealed = seal(&key(), &nonce(), &aad, PLAINTEXT);
        // Assert
        let (ct, tag) = sealed.split_at(sealed.len() - 16);
        assert_eq!(
            hex(ct),
            "d31a8d34648e60db7b86afbc53ef7ec2a4aded51296e08fea9e2b5a736ee62d63dbea45e8ca9671282fafb69da92728b1a71de0a9e060b2905d6a5b67ecd3b3692ddbd7f2d778b8c9803aee328091b58fab324e4fad675945585808b4831d7bc3ff4def08e4b7a9de576d26586cec64b6116"
        );
        assert_eq!(hex(tag), "1ae10b594f09e26a7e902ecbd0600691");
    }

    #[test]
    fn returns_plaintext_when_opening_what_was_sealed() {
        // Arrange
        let sealed = seal(&key(), &nonce(), b"aad", PLAINTEXT);
        // Act
        let opened = open(&key(), &nonce(), b"aad", &sealed).unwrap();
        // Assert
        assert_eq!(opened, PLAINTEXT);
    }

    #[test]
    fn rejects_ciphertext_when_any_bit_is_flipped() {
        // Arrange
        let sealed = seal(&key(), &nonce(), b"aad", b"short message");
        // Act / Assert
        for i in 0..sealed.len() {
            let mut tampered = sealed.clone();
            tampered[i] ^= 0x01;
            assert!(
                open(&key(), &nonce(), b"aad", &tampered).is_err(),
                "byte {i}"
            );
        }
    }

    #[test]
    fn rejects_ciphertext_when_aad_differs() {
        // Arrange
        let sealed = seal(&key(), &nonce(), b"aad", b"message");
        // Act
        let result = open(&key(), &nonce(), b"other", &sealed);
        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn rejects_input_when_shorter_than_a_tag() {
        // Arrange / Act
        let result = open(&key(), &nonce(), b"", &[0u8; 15]);
        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn matches_rfc8439_poly1305_vector_when_tagging() {
        // Arrange
        let mut k = [0u8; 32];
        k.copy_from_slice(&unhex(
            "85d6be7857556d337f4452fe42d506a80103808afb0db2fd4abff6af4149f51b",
        ));
        // Act
        let tag = poly1305(&k, b"Cryptographic Forum Research Group");
        // Assert
        assert_eq!(hex(&tag), "a8061dc1305136c6c22b8baf0c0127a9");
    }
}
