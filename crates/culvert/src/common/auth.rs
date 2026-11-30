// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! Cryptographic authentication and constant-time token comparison utilities.
//! All comments and docstrings must be in English.

use ring::digest::{SHA256, digest};
use subtle::ConstantTimeEq;

pub use crate::consts::TOKEN_MAX_LEN;

/// Cryptographic authentication utilities.
pub struct AuthToken;

impl AuthToken {
    /// Compares two token byte sequences in constant time without leaking length information.
    ///
    /// Standard slice `ConstantTimeEq` returns immediately if slice lengths differ,
    /// leaking token length through side channels. This method copies up to 256 bytes
    /// into fixed-size buffers, enforcing constant SHA-256 block compression counts before
    /// constant-time comparison. Inputs exceeding 256 bytes are rejected in constant time
    /// without timing leakages.
    pub fn constant_time_eq(candidate: &[u8], expected: &[u8]) -> bool {
        let eq_len = candidate.len().ct_eq(&expected.len());
        let mut cand_buf = [0u8; TOKEN_MAX_LEN];
        let mut exp_buf = [0u8; TOKEN_MAX_LEN];

        let cand_len = candidate.len().min(TOKEN_MAX_LEN);
        let exp_len = expected.len().min(TOKEN_MAX_LEN);
        cand_buf[..cand_len].copy_from_slice(&candidate[..cand_len]);
        exp_buf[..exp_len].copy_from_slice(&expected[..exp_len]);

        let hash_cand = digest(&SHA256, &cand_buf);
        let hash_exp = digest(&SHA256, &exp_buf);
        let overflow = (candidate.len() > TOKEN_MAX_LEN) | (expected.len() > TOKEN_MAX_LEN);
        bool::from(
            hash_cand.as_ref().ct_eq(hash_exp.as_ref())
                & eq_len
                & !subtle::Choice::from(overflow as u8),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_constant_time_token_eq() {
        let expected = b"my_secret_token_12345";

        assert!(AuthToken::constant_time_eq(expected, expected));
        assert!(AuthToken::constant_time_eq(
            b"my_secret_token_12345",
            expected
        ));

        // Different content, same length
        assert!(!AuthToken::constant_time_eq(
            b"my_secret_token_54321",
            expected
        ));

        // Different length (shorter / longer)
        assert!(!AuthToken::constant_time_eq(b"short", expected));
        assert!(!AuthToken::constant_time_eq(
            b"my_secret_token_12345_extra_long_payload",
            expected
        ));
        assert!(!AuthToken::constant_time_eq(b"", expected));

        // Exactly TOKEN_MAX_LEN (256 bytes)
        let token_256 = vec![b'a'; TOKEN_MAX_LEN];
        assert!(AuthToken::constant_time_eq(&token_256, &token_256));

        // Tokens exceeding TOKEN_MAX_LEN (256 bytes) must be rejected in constant time
        let token_300 = vec![b'a'; 300];
        assert!(
            !AuthToken::constant_time_eq(&token_300, &token_300),
            "Tokens > 256 bytes must be rejected"
        );
        assert!(!AuthToken::constant_time_eq(&token_300, &token_256));
        assert!(!AuthToken::constant_time_eq(&token_256, &token_300));

        let token_257 = vec![b'a'; 257];
        assert!(!AuthToken::constant_time_eq(&token_257, &token_256));
    }
}
