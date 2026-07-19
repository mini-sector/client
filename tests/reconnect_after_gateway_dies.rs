//! Exercises the 2s minimum reconnect gap against real wall-clock time, so it
//! runs longer than the rest of the suite. Not run by default; run it with:
//!
//!     cargo test --test reconnect_after_gateway_dies -- --ignored

mod common;

use std::time::{Duration, Instant};

use common::{bind_client_udp, send_datagram, wait_until, MockGateway};
use mini_sector_client::Config;

fn test_config(gateway_url: String, udp_port: u16, idle_timeout: Duration) -> Config {
    Config {
        gateway_url,
        session_id: "test-session".to_string(),
        udp_port,
        idle_timeout,
    }
}

#[ignore]
#[tokio::test]
async fn recovers_after_gateway_killed_mid_stream() {
    let mock = MockGateway::start().await;
    let port = mock.port();
    let (socket, client_port) = bind_client_udp().await;
    let config = test_config(mock.url(), client_port, Duration::from_secs(30));
    let _handle = tokio::spawn(mini_sector_client::serve(socket, config));

    send_datagram(client_port, b"before-kill").await;
    assert!(
        wait_until(Duration::from_secs(2), || mock.binary_messages().len() == 1).await,
        "datagram before the kill was never delivered: {:?}",
        mock.events()
    );

    // Kill the gateway (listener + accepted connection) out from under the
    // client, then immediately restart a fresh one on the same port.
    let last_attempt = Instant::now();
    mock.kill().await;
    let mock2 = MockGateway::start_on_port(port).await;

    // Datagrams keep arriving, but the client must not attempt to reconnect
    // faster than the 2s minimum gap since its last connect attempt.
    send_datagram(client_port, b"during-cooldown").await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    send_datagram(client_port, b"still-cooling").await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    send_datagram(client_port, b"still-cooling-2").await;

    assert!(
        last_attempt.elapsed() < Duration::from_secs(2),
        "test bug: cooldown assertions ran past the 2s gap they're meant to probe"
    );
    assert!(
        mock2.events().is_empty(),
        "client reconnected faster than the minimum 2s gap: {:?}",
        mock2.events()
    );

    // Wait out the remainder of the cooldown, then confirm recovery.
    let elapsed = last_attempt.elapsed();
    if elapsed < Duration::from_millis(2200) {
        tokio::time::sleep(Duration::from_millis(2200) - elapsed).await;
    }
    send_datagram(client_port, b"after-cooldown").await;

    assert!(
        wait_until(Duration::from_secs(2), || !mock2
            .binary_messages()
            .is_empty())
        .await,
        "client did not recover onto the new gateway: {:?}",
        mock2.events()
    );
}
