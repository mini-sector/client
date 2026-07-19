use std::time::Duration;

use clap::Parser;
use rand::RngExt;

const SESSION_ID_ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";

/// Forwards your game's telemetry packets, unmodified, to a mini-sector gateway session.
#[derive(Parser, Debug, Clone)]
#[command(name = "mini-sector-client", version)]
pub struct Cli {
    /// Gateway base URL, e.g. wss://gateway.dev.f1.ben-thornton.com
    #[arg(long, env = "GATEWAY_URL")]
    pub gateway_url: String,

    /// Session id used in the ingest path; random per process start if omitted
    #[arg(long, env = "SESSION_ID", default_value_t = generate_session_id())]
    pub session_id: String,

    /// UDP port to listen for telemetry datagrams on
    #[arg(long, env = "UDP_PORT", default_value_t = 20777)]
    pub udp_port: u16,

    /// Seconds of no datagrams before the gateway connection is closed
    #[arg(long, env = "IDLE_TIMEOUT_SECS", default_value_t = 45)]
    pub idle_timeout_secs: u64,
}

/// Runtime configuration for the core forwarding loop, derived from [`Cli`].
#[derive(Debug, Clone)]
pub struct Config {
    pub gateway_url: String,
    pub session_id: String,
    pub udp_port: u16,
    pub idle_timeout: Duration,
}

impl From<Cli> for Config {
    fn from(cli: Cli) -> Self {
        Config {
            gateway_url: cli.gateway_url,
            session_id: cli.session_id,
            udp_port: cli.udp_port,
            idle_timeout: Duration::from_secs(cli.idle_timeout_secs),
        }
    }
}

impl Config {
    /// The full ingest endpoint URL for this configuration.
    pub fn ingest_url(&self) -> String {
        format!(
            "{}/v1/sessions/{}/ingest",
            self.gateway_url.trim_end_matches('/'),
            self.session_id
        )
    }
}

fn generate_session_id() -> String {
    let mut rng = rand::rng();
    let len = rng.random_range(8..=12);
    (0..len)
        .map(|_| SESSION_ID_ALPHABET[rng.random_range(0..SESSION_ID_ALPHABET.len())] as char)
        .collect()
}
