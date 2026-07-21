use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::Form;
use axum::routing::post;
use axum::{Json, Router};
use mini_sector_client::auth::{self, CachedTokens, DeviceCodeResponse};
use mini_sector_client::Config;
use tokio::net::TcpListener;

fn test_config_with_authority(authority_url: String) -> Config {
    Config {
        gateway_url: "ws://localhost:1".into(),
        api_base_url: "http://localhost:1".into(),
        authority_url,
        client_id: "test-client-id".into(),
        udp_port: 0,
        idle_timeout: Duration::from_secs(30),
    }
}

// ---------------------------------------------------------------------------
// Poll state machine tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn poll_returns_token_on_success() {
    let call_count = Arc::new(AtomicU32::new(0));
    let cc = call_count.clone();

    let app = Router::new().route(
        "/oauth2/v2.0/token",
        post(move |_body: Form<Vec<(String, String)>>| {
            let cc = cc.clone();
            async move {
                let n = cc.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // First call: pending (400 per OAuth spec)
                    (
                        axum::http::StatusCode::BAD_REQUEST,
                        Json(serde_json::json!({"error": "authorization_pending"})),
                    )
                        .into_response()
                } else {
                    // Second call: success
                    Json(serde_json::json!({
                        "access_token": "test-access",
                        "refresh_token": "test-refresh",
                        "expires_in": 3600
                    }))
                    .into_response()
                }
            }
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let http = reqwest::Client::new();
    let config = test_config_with_authority(format!("http://127.0.0.1:{port}"));

    let dc = DeviceCodeResponse {
        device_code: "test-device-code".into(),
        user_code: "TEST123".into(),
        verification_uri: "https://example.com/device".into(),
        expires_in: 60,
        interval: 0, // no delay for tests
    };

    let result = auth::poll_for_token(&http, &config, &dc).await;
    assert!(result.is_ok(), "expected success, got: {result:?}");
    let token = result.unwrap();
    assert_eq!(token.access_token, "test-access");
    assert_eq!(token.refresh_token.as_deref(), Some("test-refresh"));
    assert_eq!(call_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn poll_handles_slow_down() {
    let call_count = Arc::new(AtomicU32::new(0));
    let cc = call_count.clone();

    let app = Router::new().route(
        "/oauth2/v2.0/token",
        post(move |_body: Form<Vec<(String, String)>>| {
            let cc = cc.clone();
            async move {
                let n = cc.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    (
                        axum::http::StatusCode::BAD_REQUEST,
                        Json(serde_json::json!({"error": "slow_down"})),
                    )
                        .into_response()
                } else {
                    Json(serde_json::json!({
                        "access_token": "slowed-access",
                        "refresh_token": null,
                        "expires_in": 3600
                    }))
                    .into_response()
                }
            }
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let http = reqwest::Client::new();
    let config = test_config_with_authority(format!("http://127.0.0.1:{port}"));

    let dc = DeviceCodeResponse {
        device_code: "test-dc".into(),
        user_code: "X".into(),
        verification_uri: "https://example.com".into(),
        expires_in: 60,
        interval: 0,
    };

    let result = auth::poll_for_token(&http, &config, &dc).await;
    assert!(result.is_ok());
    assert_eq!(result.unwrap().access_token, "slowed-access");
    // slow_down adds 5s to interval; we verify it reached the second call
    assert_eq!(call_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn poll_returns_error_on_expired_token() {
    let app = Router::new().route(
        "/oauth2/v2.0/token",
        post(|| async {
            (
                axum::http::StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "expired_token"})),
            )
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let http = reqwest::Client::new();
    let config = test_config_with_authority(format!("http://127.0.0.1:{port}"));

    let dc = DeviceCodeResponse {
        device_code: "test-dc".into(),
        user_code: "X".into(),
        verification_uri: "https://example.com".into(),
        expires_in: 60,
        interval: 0,
    };

    let result = auth::poll_for_token(&http, &config, &dc).await;
    assert!(result.is_err());
    let err_msg = format!("{}", result.unwrap_err());
    assert!(
        err_msg.contains("expired"),
        "expected expired error, got: {err_msg}"
    );
}

// ---------------------------------------------------------------------------
// Token cache tests
// ---------------------------------------------------------------------------

#[test]
fn cache_load_refresh_fallback() {
    let dir = std::env::temp_dir().join(format!("mini-sector-cache-test-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("tokens.json");

    // No file → None
    assert!(auth::load_cache(&path).is_none());

    // Save valid tokens → loads back
    let tokens = CachedTokens {
        access_token: "a".into(),
        refresh_token: Some("r".into()),
        expires_at: u64::MAX,
    };
    auth::save_cache(&path, &tokens);
    let loaded = auth::load_cache(&path).unwrap();
    assert_eq!(loaded.access_token, "a");
    assert!(loaded.is_access_valid());

    // Save expired tokens → loads but is_access_valid returns false
    let expired = CachedTokens {
        access_token: "expired".into(),
        refresh_token: Some("r".into()),
        expires_at: 0,
    };
    auth::save_cache(&path, &expired);
    let loaded = auth::load_cache(&path).unwrap();
    assert!(!loaded.is_access_valid());

    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Helpers: axum response conversion
// ---------------------------------------------------------------------------

use axum::response::IntoResponse;

fn _assert_into_response<T: IntoResponse>(_: T) {}
