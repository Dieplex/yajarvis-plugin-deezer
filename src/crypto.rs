//! Расшифровка аудиопотоков Deezer (Blowfish-CBC, каждый 3-й блок по 2048 байт).

use blowfish::Blowfish;
use blowfish::cipher::generic_array::GenericArray;
use blowfish::cipher::{BlockDecrypt, KeyInit};
use md5::{Digest, Md5};

/// Blowfish с порядком байтов Big-Endian (по умолчанию в крейте `blowfish`).
type BlowfishBe = Blowfish;

/// Размер блока шифрования Deezer (в байтах).
pub const CHUNK_SIZE: usize = 2048;

const BLOWFISH_SECRET: &[u8; 16] = b"g4el58wc0zvf9na1";
const BLOWFISH_IV: [u8; 8] = [0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07];
const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

/// Вычисляет 16-байтный ключ Blowfish для трека Deezer по его `track_id`.
///
/// Берёт lowercase hex MD5 от `track_id` (32 ASCII-байта) и XOR-ит первую половину,
/// вторую половину и константный секрет Deezer.
pub fn blowfish_key(track_id: &str) -> [u8; 16] {
    let digest = Md5::digest(track_id.as_bytes());
    let mut md5_hex = [0u8; 32];
    for (i, &byte) in digest.iter().enumerate() {
        md5_hex[i * 2] = HEX_LOWER[(byte >> 4) as usize];
        md5_hex[i * 2 + 1] = HEX_LOWER[(byte & 0x0f) as usize];
    }

    let mut key = [0u8; 16];
    for i in 0..16 {
        key[i] = md5_hex[i] ^ md5_hex[i + 16] ^ BLOWFISH_SECRET[i];
    }
    key
}

/// Расшифровывает `chunk` на месте алгоритмом Blowfish-CBC (Big-Endian, без паддинга)
/// с фиксированным IV `[0, 1, 2, 3, 4, 5, 6, 7]`.
///
/// Длина `chunk` должна быть кратна 8 байтам (в Deezer всегда 2048 байт).
pub fn decrypt_chunk(chunk: &mut [u8], key: &[u8; 16]) {
    let cipher = BlowfishBe::new_from_slice(key).expect("16-byte Blowfish key is always valid");
    decrypt_chunk_with_cipher(chunk, &cipher);
}

fn decrypt_chunk_with_cipher(chunk: &mut [u8], cipher: &BlowfishBe) {
    debug_assert_eq!(chunk.len() % 8, 0, "Blowfish-CBC chunk must be a multiple of 8 bytes");
    let mut iv = BLOWFISH_IV;
    for block in chunk.as_chunks_mut::<8>().0 {
        let mut next_iv = [0u8; 8];
        next_iv.copy_from_slice(block);

        cipher.decrypt_block(GenericArray::from_mut_slice(block));

        for i in 0..8 {
            block[i] ^= iv[i];
        }
        iv = next_iv;
    }
}

/// Потоковый дешифратор треков Deezer.
///
/// Накапливает входящие байты до полных блоков по `CHUNK_SIZE` (2048 байт).
/// Блоки с индексом `chunk_index % 3 == 0` расшифровываются через Blowfish-CBC,
/// остальные блоки и финальный неполный хвост (< 2048 байт) передаются без изменений.
pub struct DeezerDecryptor {
    cipher: BlowfishBe,
    chunk_index: u64,
    buf: Vec<u8>,
}

impl DeezerDecryptor {
    pub fn new(track_id: &str, start_chunk_index: u64) -> Self {
        let key = blowfish_key(track_id);
        let cipher = BlowfishBe::new_from_slice(&key).expect("16-byte Blowfish key is always valid");
        Self {
            cipher,
            chunk_index: start_chunk_index,
            buf: Vec::with_capacity(CHUNK_SIZE),
        }
    }

    /// Подаёт очередную порцию сырых байтов потока и дописывает расшифрованные полные блоки в `output`.
    pub fn process(&mut self, mut input: &[u8], output: &mut Vec<u8>) {
        if input.is_empty() {
            return;
        }

        if !self.buf.is_empty() {
            let need = CHUNK_SIZE - self.buf.len();
            if input.len() < need {
                self.buf.extend_from_slice(input);
                return;
            }
            self.buf.extend_from_slice(&input[..need]);
            input = &input[need..];

            if self.chunk_index.is_multiple_of(3) {
                decrypt_chunk_with_cipher(&mut self.buf, &self.cipher);
            }
            output.extend_from_slice(&self.buf);
            self.buf.clear();
            self.chunk_index += 1;
        }

        while input.len() >= CHUNK_SIZE {
            let (chunk, rest) = input.split_at(CHUNK_SIZE);
            input = rest;

            let start = output.len();
            output.extend_from_slice(chunk);
            if self.chunk_index.is_multiple_of(3) {
                decrypt_chunk_with_cipher(&mut output[start..], &self.cipher);
            }
            self.chunk_index += 1;
        }

        if !input.is_empty() {
            self.buf.extend_from_slice(input);
        }
    }

    /// Сбрасывает оставшийся неполный блок (< 2048 байт) в `output` без расшифровки.
    pub fn finish(&mut self, output: &mut Vec<u8>) {
        if !self.buf.is_empty() {
            output.extend_from_slice(&self.buf);
            self.buf.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cbc::Encryptor;
    use cbc::cipher::block_padding::NoPadding;
    use cbc::cipher::{BlockEncrypt, BlockEncryptMut, KeyIvInit};

    fn encrypt_chunk_manual(chunk: &mut [u8], key: &[u8; 16]) {
        let cipher = BlowfishBe::new_from_slice(key).unwrap();
        let mut iv = BLOWFISH_IV;
        for block in chunk.as_chunks_mut::<8>().0 {
            for i in 0..8 {
                block[i] ^= iv[i];
            }
            cipher.encrypt_block(GenericArray::from_mut_slice(block));
            iv.copy_from_slice(block);
        }
    }

    #[test]
    fn blowfish_key_is_deterministic_and_matches_xor_formula() {
        let track_id = "3135556";
        let key1 = blowfish_key(track_id);
        let key2 = blowfish_key(track_id);
        assert_eq!(key1, key2);

        // MD5("3135556") computed independently via hex formatting.
        let digest = Md5::digest(track_id.as_bytes());
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex.len(), 32);
        let hex_bytes = hex.as_bytes();
        let secret = b"g4el58wc0zvf9na1";

        let mut expected = [0u8; 16];
        for i in 0..16 {
            expected[i] = hex_bytes[i] ^ hex_bytes[i + 16] ^ secret[i];
        }
        assert_eq!(key1, expected);

        // Different track IDs produce different keys.
        assert_ne!(key1, blowfish_key("3135557"));
    }

    #[test]
    fn decrypt_chunk_round_trip_with_cbc_crate() {
        let key = blowfish_key("123456789");
        let plaintext: Vec<u8> = (0..CHUNK_SIZE).map(|i| ((i * 37 + 13) % 256) as u8).collect();

        // Encrypt using the `cbc` crate to verify full compatibility with standard Blowfish-CBC.
        let mut encrypted = plaintext.clone();
        let enc = Encryptor::<BlowfishBe>::new_from_slices(&key, &BLOWFISH_IV).unwrap();
        let ct_len = enc
            .encrypt_padded_mut::<NoPadding>(&mut encrypted, CHUNK_SIZE)
            .unwrap()
            .len();
        assert_eq!(ct_len, CHUNK_SIZE);
        assert_ne!(encrypted, plaintext);

        // Also verify manual encryption matches `cbc::Encryptor`.
        let mut manual_enc = plaintext.clone();
        encrypt_chunk_manual(&mut manual_enc, &key);
        assert_eq!(encrypted, manual_enc);

        // Decrypt with our function and compare to original plaintext.
        decrypt_chunk(&mut encrypted, &key);
        assert_eq!(encrypted, plaintext);
    }

    #[test]
    fn streaming_decryptor_handles_arbitrary_slices_and_trailing_bytes() {
        let track_id = "987654321";
        let key = blowfish_key(track_id);

        // 7 full chunks (indices 0..7) + 517 trailing bytes.
        let total_len = 7 * CHUNK_SIZE + 517;
        let plaintext: Vec<u8> = (0..total_len).map(|i| ((i * 19 + 7) % 251) as u8).collect();

        // Build Deezer wire format: encrypt chunks 0, 3, 6; leave 1, 2, 4, 5 and tail untouched.
        let mut wire = plaintext.clone();
        for chunk_idx in [0usize, 3, 6] {
            let start = chunk_idx * CHUNK_SIZE;
            encrypt_chunk_manual(&mut wire[start..start + CHUNK_SIZE], &key);
        }

        // Verify encrypted chunks differ and unencrypted chunks + tail match plaintext.
        for chunk_idx in 0..7 {
            let start = chunk_idx * CHUNK_SIZE;
            let end = start + CHUNK_SIZE;
            if chunk_idx % 3 == 0 {
                assert_ne!(&wire[start..end], &plaintext[start..end]);
            } else {
                assert_eq!(&wire[start..end], &plaintext[start..end]);
            }
        }
        assert_eq!(&wire[7 * CHUNK_SIZE..], &plaintext[7 * CHUNK_SIZE..]);

        // Feed the decryptor in uneven slices (small, large, single-byte, empty).
        let slice_sizes = [0, 1, 100, 5000, 17, 2048, 333, 4096, 123];
        let mut decryptor = DeezerDecryptor::new(track_id, 0);
        let mut out = Vec::new();
        let mut pos = 0;
        let mut step = 0;
        while pos < wire.len() {
            let take = slice_sizes[step % slice_sizes.len()].min(wire.len() - pos);
            decryptor.process(&wire[pos..pos + take], &mut out);
            pos += take;
            step += 1;
        }
        decryptor.finish(&mut out);

        assert_eq!(out, plaintext);
    }

    #[test]
    fn streaming_decryptor_supports_nonzero_start_chunk_index() {
        let track_id = "424242";
        let key = blowfish_key(track_id);

        // Simulate seeking to chunk 2: chunks 2 (plain), 3 (encrypted), 4 (plain) + 99 trailing bytes.
        let total_len = 3 * CHUNK_SIZE + 99;
        let plaintext: Vec<u8> = (0..total_len).map(|i| (i % 256) as u8).collect();
        let mut wire = plaintext.clone();
        // Relative index 1 corresponds to global chunk_index 3 (3 % 3 == 0).
        encrypt_chunk_manual(&mut wire[CHUNK_SIZE..2 * CHUNK_SIZE], &key);

        let mut decryptor = DeezerDecryptor::new(track_id, 2);
        let mut out = Vec::new();
        decryptor.process(&wire[..1500], &mut out);
        decryptor.process(&wire[1500..4500], &mut out);
        decryptor.process(&wire[4500..], &mut out);
        decryptor.finish(&mut out);

        assert_eq!(out, plaintext);
    }
}
