//! Connection secrets, encrypted with AES-256-GCM.
//!
//! The key comes from `DATAKILN_MASTER_KEY` (base64 of 32 bytes) or from `master.key` in the
//! data directory, created on first start with owner-only permissions. Each ciphertext is
//! bound to its secret's name, so values cannot be swapped between names in the database.

use crate::error::{ApiError, ApiResult};
use aes_gcm::aead::{Aead, AeadCore, KeyInit, OsRng, Payload};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use base64::Engine;
use std::path::Path;

pub struct Vault {
    cipher: Aes256Gcm,
}

impl Vault {
    pub fn load(data_dir: &Path) -> ApiResult<Self> {
        let b64 = base64::engine::general_purpose::STANDARD;
        let key = match std::env::var("DATAKILN_MASTER_KEY") {
            Ok(k) => b64.decode(k.trim()).map_err(|_| ApiError::internal("DATAKILN_MASTER_KEY is not base64"))?,
            Err(_) => {
                let path = data_dir.join("master.key");
                if path.exists() {
                    b64.decode(std::fs::read_to_string(&path).map_err(ApiError::internal)?.trim())
                        .map_err(|_| ApiError::internal("master.key is not base64"))?
                } else {
                    let key = Aes256Gcm::generate_key(OsRng);
                    write_private(&path, &b64.encode(key))?;
                    key.to_vec()
                }
            }
        };
        if key.len() != 32 {
            return Err(ApiError::internal("the master key must be 32 bytes"));
        }
        Ok(Self { cipher: Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key)) })
    }

    pub fn encrypt(&self, name: &str, value: &str) -> ApiResult<(Vec<u8>, Vec<u8>)> {
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let ct = self
            .cipher
            .encrypt(&nonce, Payload { msg: value.as_bytes(), aad: name.as_bytes() })
            .map_err(|_| ApiError::internal("encryption failed"))?;
        Ok((nonce.to_vec(), ct))
    }

    pub fn decrypt(&self, name: &str, nonce: &[u8], ct: &[u8]) -> Option<String> {
        if nonce.len() != 12 {
            return None;
        }
        let pt = self.cipher.decrypt(Nonce::from_slice(nonce), Payload { msg: ct, aad: name.as_bytes() }).ok()?;
        String::from_utf8(pt).ok()
    }
}

fn write_private(path: &Path, text: &str) -> ApiResult<()> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    let mut f = opts.open(path).map_err(ApiError::internal)?;
    f.write_all(text.as_bytes()).map_err(ApiError::internal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_name_binding() {
        let tmp = tempfile::tempdir().unwrap();
        let v = Vault::load(tmp.path()).unwrap();
        let (n, c) = v.encrypt("pg", "s3cret").unwrap();
        assert_eq!(v.decrypt("pg", &n, &c).as_deref(), Some("s3cret"));
        assert_eq!(v.decrypt("other", &n, &c), None);
        // The key persists: a new vault on the same directory decrypts.
        assert_eq!(Vault::load(tmp.path()).unwrap().decrypt("pg", &n, &c).as_deref(), Some("s3cret"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(tmp.path().join("master.key")).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }
}
