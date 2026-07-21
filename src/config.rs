use std::time::Duration;

use clap::Parser;

/// Forwards your game's telemetry packets, unmodified, to a mini-sector gateway session.
#[derive(Parser, Debug, Clone)]
#[command(name = "mini-sector-client", version)]
pub struct Cli {
    /// Gateway base URL
    #[arg(
        long,
        env = "GATEWAY_URL",
        default_value = "wss://gateway.dev.f1.ben-thornton.com"
    )]
    pub gateway_url: String,

    /// API base URL for session management
    #[arg(
        long,
        env = "API_BASE_URL",
        default_value = "https://api.dev.f1.ben-thornton.com"
    )]
    pub api_base_url: String,

    /// CIAM authority URL
    #[arg(
        long,
        env = "AUTHORITY_URL",
        default_value = "https://devminisector.ciamlogin.com/devminisector.onmicrosoft.com"
    )]
    pub authority_url: String,

    /// OAuth client ID for the native client
    #[arg(
        long,
        env = "CLIENT_ID",
        default_value = "7cef6fe2-ca3a-4475-ab0e-2ce3f7a72577"
    )]
    pub client_id: String,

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
    pub api_base_url: String,
    pub authority_url: String,
    pub client_id: String,
    pub udp_port: u16,
    pub idle_timeout: Duration,
}

impl Config {
    pub fn scope(&self) -> String {
        "openid offline_access api://mini-sector-api/Sessions.ReadWrite".to_string()
    }
}

impl From<Cli> for Config {
    fn from(cli: Cli) -> Self {
        Config {
            gateway_url: cli.gateway_url,
            api_base_url: cli.api_base_url,
            authority_url: cli.authority_url,
            client_id: cli.client_id,
            udp_port: cli.udp_port,
            idle_timeout: Duration::from_secs(cli.idle_timeout_secs),
        }
    }
}
