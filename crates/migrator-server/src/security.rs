use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::Sha256;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

pub const SESSION_COOKIE_NAME: &str = "migrator_sid";
const SESSION_TTL: Duration = Duration::from_secs(12 * 3600);

/// Multi-tiered secret resolution: ENV -> local 0600 file -> ephemeral CSPRNG.
pub fn load_or_generate_secret(app_dir: &Path) -> Vec<u8> {
    if let Ok(env_val) = std::env::var("MIGRATOR_SECRET_KEY") {
        let trimmed = env_val.trim();
        if trimmed.len() >= 32 {
            return trimmed.as_bytes().to_vec();
        }
    }

    let secret_file = app_dir.join(".migrator_session.secret");
    if let Ok(text) = fs::read_to_string(&secret_file) {
        let trimmed = text.trim();
        if trimmed.len() >= 32 {
            return trimmed.as_bytes().to_vec();
        }
    }

    let mut raw = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut raw);
    let hex_secret = hex::encode(raw);
    if fs::write(&secret_file, &hex_secret).is_ok() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&secret_file, fs::Permissions::from_mode(0o600));
        }
    }
    hex_secret.into_bytes()
}

pub struct LocalSessionManager {
    secret: Vec<u8>,
    sessions: Mutex<HashMap<String, Instant>>,
    rate_buckets: Mutex<HashMap<String, Vec<Instant>>>,
}

impl LocalSessionManager {
    pub fn new(secret: Vec<u8>) -> Self {
        Self {
            secret,
            sessions: Mutex::new(HashMap::new()),
            rate_buckets: Mutex::new(HashMap::new()),
        }
    }

    pub fn create_session(&self) -> String {
        let mut bytes = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut bytes);
        let sid = URL_SAFE_NO_PAD.encode(bytes);
        let now = Instant::now();
        let mut map = self.sessions.lock().unwrap();
        map.retain(|_, exp| *exp > now);
        map.insert(sid.clone(), now + SESSION_TTL);
        sid
    }

    pub fn validate_session(&self, sid: &str) -> bool {
        if sid.is_empty() {
            return false;
        }
        let now = Instant::now();
        let mut map = self.sessions.lock().unwrap();
        match map.get_mut(sid) {
            Some(exp) if *exp > now => {
                *exp = now + SESSION_TTL;
                true
            }
            _ => {
                map.remove(sid);
                false
            }
        }
    }

    pub fn derive_csrf_token(&self, sid: &str) -> String {
        let mut mac =
            HmacSha256::new_from_slice(&self.secret).expect("HMAC accepts keys of any length");
        mac.update(sid.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    pub fn verify_csrf_token(&self, sid: &str, token: &str) -> bool {
        if sid.is_empty() || token.trim().is_empty() {
            return false;
        }
        let expected = self.derive_csrf_token(sid);
        let a = expected.as_bytes();
        let b = token.trim().as_bytes();
        a.len() == b.len() && bool::from(a.ct_eq(b))
    }

    pub fn check_rate_limit(&self, key: &str, max_requests: usize, window_sec: f64) -> bool {
        let now = Instant::now();
        let window = Duration::from_secs_f64(window_sec);
        let mut map = self.rate_buckets.lock().unwrap();
        let bucket = map.entry(key.to_string()).or_default();
        bucket.retain(|&ts| now.duration_since(ts) < window);
        if bucket.len() >= max_requests {
            return false;
        }
        bucket.push(now);
        true
    }
}
