use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::Config;

// ---------------------------------------------------------------------------
// OAuth response types
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct DeviceCodeResponse {
    pub device_code: String,
    pub user_code: String,
    pub verification_uri: String,
    pub expires_in: u64,
    pub interval: u64,
}

#[derive(Debug, Deserialize)]
pub struct TokenResponse {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_in: u64,
}

#[derive(Debug, Deserialize)]
pub struct TokenErrorResponse {
    pub error: String,
}

// ---------------------------------------------------------------------------
// API response types
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct CreateSessionResponse {
    pub session_id: String,
    pub link_id: String,
    pub ingest_token: String,
}

#[derive(Debug, Deserialize)]
pub struct IngestTokenResponse {
    pub ingest_token: String,
}

// ---------------------------------------------------------------------------
// Cached tokens (persisted to disk)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedTokens {
    pub access_token: String,
    pub refresh_token: Option<String>,
    /// Unix timestamp (seconds) at which the access token expires.
    pub expires_at: u64,
}

impl CachedTokens {
    pub fn from_token_response(resp: &TokenResponse) -> Self {
        let now = now_secs();
        Self {
            access_token: resp.access_token.clone(),
            refresh_token: resp.refresh_token.clone(),
            expires_at: now + resp.expires_in,
        }
    }

    pub fn is_access_valid(&self) -> bool {
        now_secs() + 60 < self.expires_at
    }
}

// ---------------------------------------------------------------------------
// Session state (held for the process lifetime)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct SessionInfo {
    pub session_id: String,
    pub link_id: String,
    pub ingest_token: String,
    pub ingest_token_exp: u64,
}

impl SessionInfo {
    pub fn ingest_token_remaining_secs(&self) -> i64 {
        self.ingest_token_exp as i64 - now_secs() as i64
    }
}

// ---------------------------------------------------------------------------
// Top-level authenticate: cache → refresh → device code
// ---------------------------------------------------------------------------

pub async fn authenticate(http: &reqwest::Client, config: &Config) -> Result<CachedTokens> {
    let cache_path = token_cache_path();

    // Try cached access token
    if let Some(cached) = load_cache(&cache_path) {
        if cached.is_access_valid() {
            tracing::info!("using cached access token");
            return Ok(cached);
        }

        // Try refresh
        if let Some(ref rt) = cached.refresh_token {
            tracing::info!("access token expired, attempting silent refresh");
            match refresh_token(http, config, rt).await {
                Ok(resp) => {
                    let tokens = CachedTokens::from_token_response(&resp);
                    save_cache(&cache_path, &tokens);
                    tracing::info!("token refreshed successfully");
                    return Ok(tokens);
                }
                Err(e) => {
                    tracing::warn!("refresh failed: {e:#}");
                }
            }
        }
    }

    // Fall through to device code flow
    tracing::info!("starting device code sign-in");
    let resp = device_code_flow(http, config).await?;
    let tokens = CachedTokens::from_token_response(&resp);
    save_cache(&cache_path, &tokens);
    Ok(tokens)
}

// ---------------------------------------------------------------------------
// Device code flow
// ---------------------------------------------------------------------------

pub async fn device_code_flow(http: &reqwest::Client, config: &Config) -> Result<TokenResponse> {
    let dc = request_device_code(http, config).await?;

    eprintln!();
    eprintln!("  To sign in, open: {}", dc.verification_uri);
    eprintln!("  Enter code:       {}", dc.user_code);
    eprintln!();

    poll_for_token(http, config, &dc).await
}

pub async fn request_device_code(
    http: &reqwest::Client,
    config: &Config,
) -> Result<DeviceCodeResponse> {
    let url = format!("{}/oauth2/v2.0/devicecode", config.authority_url);
    let resp = http
        .post(&url)
        .form(&[
            ("client_id", config.client_id.as_str()),
            ("scope", &config.scope()),
        ])
        .send()
        .await
        .context("device code request failed")?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("device code request returned {status}: {body}");
    }

    resp.json()
        .await
        .context("failed to parse device code response")
}

pub async fn poll_for_token(
    http: &reqwest::Client,
    config: &Config,
    dc: &DeviceCodeResponse,
) -> Result<TokenResponse> {
    let url = format!("{}/oauth2/v2.0/token", config.authority_url);
    let mut interval = Duration::from_secs(dc.interval);
    let deadline = std::time::Instant::now() + Duration::from_secs(dc.expires_in);

    loop {
        tokio::time::sleep(interval).await;

        if std::time::Instant::now() >= deadline {
            bail!("device code expired before user completed sign-in");
        }

        let resp = http
            .post(&url)
            .form(&[
                ("client_id", config.client_id.as_str()),
                ("device_code", dc.device_code.as_str()),
                ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
            ])
            .send()
            .await
            .context("token poll request failed")?;

        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .context("failed to read token response body")?;

        if status.is_success() {
            return serde_json::from_slice(&body).context("failed to parse token response");
        }

        let err: TokenErrorResponse =
            serde_json::from_slice(&body).context("failed to parse error response")?;

        match err.error.as_str() {
            "authorization_pending" => continue,
            "slow_down" => {
                interval += Duration::from_secs(5);
                continue;
            }
            "expired_token" => bail!("device code expired"),
            other => bail!("token endpoint error: {other}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Refresh token
// ---------------------------------------------------------------------------

async fn refresh_token(
    http: &reqwest::Client,
    config: &Config,
    refresh_token: &str,
) -> Result<TokenResponse> {
    let url = format!("{}/oauth2/v2.0/token", config.authority_url);
    let resp = http
        .post(&url)
        .form(&[
            ("client_id", config.client_id.as_str()),
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
            ("scope", &config.scope()),
        ])
        .send()
        .await
        .context("refresh request failed")?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("refresh returned {status}: {body}");
    }

    resp.json()
        .await
        .context("failed to parse refresh response")
}

// ---------------------------------------------------------------------------
// Session creation + ingest token refresh
// ---------------------------------------------------------------------------

pub async fn create_session(
    http: &reqwest::Client,
    config: &Config,
    tokens: &CachedTokens,
) -> Result<SessionInfo> {
    let url = format!("{}/v1/sessions", config.api_base_url);
    let resp = http
        .post(&url)
        .bearer_auth(&tokens.access_token)
        .send()
        .await
        .context("create session request failed")?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("create session returned {status}: {body}");
    }

    let body: CreateSessionResponse = resp
        .json()
        .await
        .context("failed to parse session response")?;
    let exp = extract_jwt_exp(&body.ingest_token).unwrap_or(now_secs() + 300);

    Ok(SessionInfo {
        session_id: body.session_id,
        link_id: body.link_id,
        ingest_token: body.ingest_token,
        ingest_token_exp: exp,
    })
}

pub async fn refresh_ingest_token(
    http: &reqwest::Client,
    config: &Config,
    tokens: &CachedTokens,
    link_id: &str,
    session_id: &str,
) -> Result<(String, u64)> {
    let url = format!(
        "{}/v1/links/{}/ingest-token",
        config.api_base_url, link_id
    );
    let resp = http
        .post(&url)
        .bearer_auth(&tokens.access_token)
        .json(&serde_json::json!({ "session_id": session_id }))
        .send()
        .await
        .context("ingest-token refresh request failed")?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        bail!("ingest-token refresh returned {status}: {body}");
    }

    let body: IngestTokenResponse = resp
        .json()
        .await
        .context("failed to parse ingest-token response")?;
    let exp = extract_jwt_exp(&body.ingest_token).unwrap_or(now_secs() + 300);
    Ok((body.ingest_token, exp))
}

// ---------------------------------------------------------------------------
// Token cache file I/O
// ---------------------------------------------------------------------------

fn token_cache_path() -> PathBuf {
    if let Some(dirs) = directories::ProjectDirs::from("com", "mini-sector", "mini-sector-client") {
        dirs.config_dir().join("tokens.json")
    } else {
        PathBuf::from(".mini-sector-tokens.json")
    }
}

pub fn load_cache(path: &PathBuf) -> Option<CachedTokens> {
    let data = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&data).ok()
}

pub fn save_cache(path: &PathBuf, tokens: &CachedTokens) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let data = match serde_json::to_string_pretty(tokens) {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!("failed to serialize token cache: {e}");
            return;
        }
    };
    if let Err(e) = std::fs::write(path, &data) {
        tracing::warn!(path = %path.display(), "failed to write token cache: {e}");
    }

    // Restrict permissions on Unix
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
}

// ---------------------------------------------------------------------------
// JWT helpers
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct JwtPayload {
    exp: u64,
}

pub fn extract_jwt_exp(token: &str) -> Option<u64> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return None;
    }
    let payload =
        base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, parts[1]).ok()?;
    let claims: JwtPayload = serde_json::from_slice(&payload).ok()?;
    Some(claims.exp)
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_secs()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;

    fn make_jwt(exp: u64) -> String {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"alg":"EdDSA","typ":"JWT"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::json!({"exp": exp, "sub": "test"}).to_string());
        format!("{header}.{payload}.fakesig")
    }

    #[test]
    fn extract_jwt_exp_parses_valid_token() {
        let token = make_jwt(1700000000);
        assert_eq!(extract_jwt_exp(&token), Some(1700000000));
    }

    #[test]
    fn extract_jwt_exp_returns_none_for_garbage() {
        assert_eq!(extract_jwt_exp("not-a-jwt"), None);
    }

    #[test]
    fn cached_tokens_validity() {
        let valid = CachedTokens {
            access_token: "t".into(),
            refresh_token: None,
            expires_at: now_secs() + 300,
        };
        assert!(valid.is_access_valid());

        let expired = CachedTokens {
            access_token: "t".into(),
            refresh_token: None,
            expires_at: now_secs() + 30,
        };
        assert!(!expired.is_access_valid());
    }

    #[test]
    fn token_cache_round_trip() {
        let dir = std::env::temp_dir().join(format!("mini-sector-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("tokens.json");

        let tokens = CachedTokens {
            access_token: "access".into(),
            refresh_token: Some("refresh".into()),
            expires_at: 9999999999,
        };
        save_cache(&path, &tokens);
        let loaded = load_cache(&path).expect("should load");
        assert_eq!(loaded.access_token, "access");
        assert_eq!(loaded.refresh_token.as_deref(), Some("refresh"));
        assert_eq!(loaded.expires_at, 9999999999);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_cache_returns_none_for_missing_file() {
        let path = PathBuf::from("/nonexistent/path/tokens.json");
        assert!(load_cache(&path).is_none());
    }
}
