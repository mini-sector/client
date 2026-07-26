pub mod auth;
pub mod config;

use std::time::{Duration, Instant};

use futures_util::SinkExt;
use tokio::net::UdpSocket;
use tokio_tungstenite::tungstenite::Message;

pub use config::Config;

/// Minimum gap between gateway connect attempts, so a dead gateway can't turn
/// a 60Hz stream of datagrams into a connect storm.
const MIN_RECONNECT_GAP: Duration = Duration::from_secs(2);

/// Receive buffer size; must be large enough to hold the largest expected
/// telemetry datagram (packets up to 2048 bytes must arrive untruncated).
const RECV_BUF_SIZE: usize = 2048;

/// Binds the configured UDP port, authenticates, and runs the forwarding loop.
pub async fn run(config: Config) -> anyhow::Result<()> {
    let http = reqwest::Client::new();
    let tokens = auth::authenticate(&http, &config).await?;

    let socket = UdpSocket::bind(("0.0.0.0", config.udp_port)).await?;
    tracing::info!(
        udp_port = config.udp_port,
        gateway_url = %config.gateway_url,
        idle_timeout_secs = config.idle_timeout.as_secs(),
        "mini-sector-client starting"
    );
    serve(socket, config, http, tokens).await
}

/// Runs the waiting/connected forwarding loop against an already-bound UDP
/// socket. Split out from [`run`] so tests can bind an ephemeral port
/// themselves and drive the loop directly.
pub async fn serve(
    socket: UdpSocket,
    config: Config,
    http: reqwest::Client,
    tokens: auth::CachedTokens,
) -> anyhow::Result<()> {
    let mut buf = vec![0u8; RECV_BUF_SIZE];
    let mut last_attempt: Option<Instant> = None;
    let mut session: Option<auth::SessionInfo> = None;

    loop {
        // Waiting: block for a datagram (or Ctrl-C) before attempting a connect.
        let n = tokio::select! {
            res = socket.recv(&mut buf) => res?,
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("shutdown requested, exiting");
                return Ok(());
            }
        };

        if let Some(t) = last_attempt {
            if t.elapsed() < MIN_RECONNECT_GAP {
                tracing::debug!("dropping datagram, reconnect throttled");
                continue;
            }
        }
        last_attempt = Some(Instant::now());

        // Create session on first connect (lazy)
        if session.is_none() {
            match auth::create_session(&http, &config, &tokens).await {
                Ok(s) => {
                    tracing::info!(session_id = %s.session_id, link_id = %s.link_id, "session created");
                    eprintln!();
                    eprintln!("  Link ID:    {}", s.link_id);
                    eprintln!("  Session ID: {}", s.session_id);
                    eprintln!();
                    session = Some(s);
                }
                Err(e) => {
                    tracing::warn!(error = %e, "failed to create session");
                    continue;
                }
            }
        }

        let sess = session.as_mut().unwrap();

        // Refresh ingest token if it has <=60s of validity remaining
        if sess.ingest_token_remaining_secs() <= 60 {
            match auth::refresh_ingest_token(&http, &config, &tokens, &sess.link_id, &sess.session_id).await {
                Ok((new_token, new_exp)) => {
                    tracing::info!("ingest token refreshed");
                    sess.ingest_token = new_token;
                    sess.ingest_token_exp = new_exp;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "failed to refresh ingest token");
                    continue;
                }
            }
        }

        let ingest_url = format!(
            "{}/v1/sessions/{}/ingest?token={}",
            config.gateway_url.trim_end_matches('/'),
            sess.session_id,
            sess.ingest_token
        );

        let mut ws = match tokio_tungstenite::connect_async(&ingest_url).await {
            Ok((ws, _)) => {
                tracing::info!(session_id = %sess.session_id, "connected to gateway");
                ws
            }
            Err(error) => {
                tracing::warn!(%error, "gateway connect failed");
                continue;
            }
        };

        if let Err(error) = ws.send(Message::binary(buf[..n].to_vec())).await {
            tracing::warn!(%error, "send failed immediately after connect");
            continue;
        }

        // Connected: forward datagrams until idle timeout, Ctrl-C, or a send failure.
        loop {
            let idle = tokio::time::sleep(config.idle_timeout);
            tokio::select! {
                res = socket.recv(&mut buf) => {
                    let n = res?;
                    if let Err(error) = ws.send(Message::binary(buf[..n].to_vec())).await {
                        tracing::warn!(%error, "gateway connection dropped");
                        break;
                    }
                }
                _ = idle => {
                    let _ = ws.close(None).await;
                    tracing::info!("idle timeout, disconnecting");
                    break;
                }
                _ = tokio::signal::ctrl_c() => {
                    let _ = ws.close(None).await;
                    tracing::info!("shutdown requested, exiting");
                    return Ok(());
                }
            }
        }
    }
}
