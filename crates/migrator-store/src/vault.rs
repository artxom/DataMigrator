use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use migrator_model::{MigratorError, MigratorResult};
use rand::RngCore;
use std::fs;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

const PREFIX_AEAD_V2: &str = "aead:v2:";
const PREFIX_LEGACY_B64: &str = "b64:v1:";

/// Pure-Rust XChaCha20-Poly1305 AEAD credential vault.
/// NEVER downgrades to plaintext or Base64 on write!
pub struct CredentialVault {
    key: Zeroizing<[u8; 32]>,
    #[allow(dead_code)]
    key_path: PathBuf,
}

impl CredentialVault {
    pub fn open(key_dir: &Path) -> MigratorResult<Self> {
        fs::create_dir_all(key_dir)?;
        let key_path = key_dir.join(".migrator_vault.key");

        let key = if key_path.exists() {
            let raw = fs::read_to_string(&key_path)?;
            let decoded = B64
                .decode(raw.trim())
                .map_err(|e| MigratorError::Crypto(format!("读取密钥文件失败: {e}")))?;
            if decoded.len() != 32 {
                return Err(MigratorError::Crypto(format!(
                    "密钥长度无效 ({} bytes)，期望 32 bytes",
                    decoded.len()
                )));
            }
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&decoded);
            Zeroizing::new(arr)
        } else {
            let mut arr = [0u8; 32];
            rand::thread_rng().fill_bytes(&mut arr);
            let encoded = B64.encode(arr);
            fs::write(&key_path, encoded)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600));
            }
            Zeroizing::new(arr)
        };

        Ok(Self { key, key_path })
    }

    pub fn encrypt(&self, plaintext: &str) -> MigratorResult<String> {
        if plaintext.is_empty() {
            return Ok(String::new());
        }
        let cipher = XChaCha20Poly1305::new(self.key.as_ref().into());
        let mut nonce_bytes = [0u8; 24];
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        let nonce = XNonce::from_slice(&nonce_bytes);

        let ciphertext = cipher
            .encrypt(nonce, plaintext.as_bytes())
            .map_err(|e| MigratorError::Crypto(format!("AEAD 加密失败: {e}")))?;

        let mut combined = Vec::with_capacity(24 + ciphertext.len());
        combined.extend_from_slice(&nonce_bytes);
        combined.extend_from_slice(&ciphertext);
        Ok(format!("{PREFIX_AEAD_V2}{}", B64.encode(&combined)))
    }

    pub fn decrypt(&self, stored: &str) -> MigratorResult<String> {
        if stored.is_empty() {
            return Ok(String::new());
        }
        if let Some(payload) = stored.strip_prefix(PREFIX_AEAD_V2) {
            let raw = B64
                .decode(payload)
                .map_err(|e| MigratorError::Crypto(format!("密文 Base64 解码失败: {e}")))?;
            if raw.len() < 24 + 16 {
                return Err(MigratorError::Crypto("密文长度损坏".into()));
            }
            let (nonce_bytes, ct) = raw.split_at(24);
            let cipher = XChaCha20Poly1305::new(self.key.as_ref().into());
            let plaintext = cipher
                .decrypt(XNonce::from_slice(nonce_bytes), ct)
                .map_err(|e| MigratorError::Crypto(format!("AEAD 认证解密失败: {e}")))?;
            return String::from_utf8(plaintext)
                .map_err(|e| MigratorError::Crypto(format!("明文 UTF-8 编码错误: {e}")));
        }

        // One-way migration read compatibility for legacy Python v5 `b64:v1:` rows.
        if let Some(payload) = stored.strip_prefix(PREFIX_LEGACY_B64) {
            let raw = B64
                .decode(payload)
                .map_err(|e| MigratorError::Crypto(format!("旧版密文读取失败: {e}")))?;
            return String::from_utf8(raw)
                .map_err(|e| MigratorError::Crypto(format!("旧版明文 UTF-8 错误: {e}")));
        }

        Err(MigratorError::Crypto(
            "不支持或已损坏的凭据格式（拒绝明文读取）".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tempfile::TempDir;

    #[test]
    fn test_aead_roundtrip_and_no_plaintext_leak() {
        let dir = TempDir::new().unwrap();
        let vault = CredentialVault::open(dir.path()).unwrap();
        let secret = "P@ssw0rd_银行生产密码!#2026";
        let enc = vault.encrypt(secret).unwrap();

        assert!(enc.starts_with(PREFIX_AEAD_V2));
        assert!(!enc.contains(secret));
        assert!(!enc.starts_with(PREFIX_LEGACY_B64));

        // Same plaintext produces distinct ciphertext due to random 192-bit nonce
        let enc2 = vault.encrypt(secret).unwrap();
        assert_ne!(enc, enc2);

        // Re-opening vault from disk decrypts identically
        let vault2 = CredentialVault::open(dir.path()).unwrap();
        assert_eq!(vault2.decrypt(&enc).unwrap(), secret);
        assert_eq!(vault2.decrypt(&enc2).unwrap(), secret);
    }

    #[test]
    fn test_tampered_ciphertext_is_rejected() {
        let dir = TempDir::new().unwrap();
        let vault = CredentialVault::open(dir.path()).unwrap();
        let mut enc = vault.encrypt("super_secret").unwrap();
        enc.push('A');
        assert!(vault.decrypt(&enc).is_err());
    }

    proptest! {
        #[test]
        fn prop_vault_roundtrips_arbitrary_utf8(s in "\\PC{0,128}") {
            let dir = TempDir::new().unwrap();
            let vault = CredentialVault::open(dir.path()).unwrap();
            let enc = vault.encrypt(&s).unwrap();
            let dec = vault.decrypt(&enc).unwrap();
            prop_assert_eq!(dec, s);
        }
    }
}
