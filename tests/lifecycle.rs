mod common;

use std::time::Duration;

use common::{
    bind_client_udp, send_datagram, test_config, test_tokens, wait_until, MockApi, MockGateway,
};

/// No datagram, no connection; the first datagram triggers a connect and is
/// itself delivered (not dropped waiting for the handshake).
#[tokio::test]
async fn connects_lazily_on_first_datagram() {
    let mock = MockGateway::start().await;
    let api = MockApi::start().await;
    let (socket, client_port) = bind_client_udp().await;
    let config = test_config(mock.url(), api.url(), client_port, Duration::from_secs(30));
    let http = reqwest::Client::new();
    let _handle = tokio::spawn(mini_sector_client::serve(
        socket,
        config,
        http,
        test_tokens(),
    ));

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        mock.events().is_empty(),
        "client connected before any datagram arrived: {:?}",
        mock.events()
    );

    send_datagram(client_port, b"hello-telemetry").await;

    let delivered = wait_until(Duration::from_secs(2), || {
        mock.binary_messages() == vec![b"hello-telemetry".to_vec()]
    })
    .await;
    assert!(
        delivered,
        "first datagram was not delivered: {:?}",
        mock.events()
    );
}

/// N datagrams, including one over 1KB, arrive at the gateway as N binary
/// messages with byte-for-byte identical, unmodified payloads.
#[tokio::test]
async fn forwards_many_datagrams_unmodified() {
    let mock = MockGateway::start().await;
    let api = MockApi::start().await;
    let (socket, client_port) = bind_client_udp().await;
    let config = test_config(mock.url(), api.url(), client_port, Duration::from_secs(30));
    let http = reqwest::Client::new();
    let _handle = tokio::spawn(mini_sector_client::serve(
        socket,
        config,
        http,
        test_tokens(),
    ));

    let mut expected = Vec::new();
    for i in 0..12u8 {
        let payload = if i == 6 { vec![i; 1500] } else { vec![i; 40] };
        send_datagram(client_port, &payload).await;
        expected.push(payload);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let delivered = wait_until(Duration::from_secs(3), || {
        mock.binary_messages().len() == expected.len()
    })
    .await;
    assert!(
        delivered,
        "expected {} messages, got {}: {:?}",
        expected.len(),
        mock.binary_messages().len(),
        mock.events()
    );
    assert_eq!(mock.binary_messages(), expected);
}

/// No datagram for the idle timeout closes the WebSocket cleanly (a real
/// Close frame, not a dropped TCP connection); a later datagram reconnects.
#[tokio::test]
async fn idle_timeout_closes_cleanly_then_reconnects() {
    let mock = MockGateway::start().await;
    let api = MockApi::start().await;
    let (socket, client_port) = bind_client_udp().await;
    let idle_timeout = Duration::from_millis(400);
    let config = test_config(mock.url(), api.url(), client_port, idle_timeout);
    let http = reqwest::Client::new();
    let _handle = tokio::spawn(mini_sector_client::serve(
        socket,
        config,
        http,
        test_tokens(),
    ));

    send_datagram(client_port, b"first").await;
    assert!(
        wait_until(Duration::from_secs(2), || mock.binary_messages().len() == 1).await,
        "first datagram never arrived: {:?}",
        mock.events()
    );

    assert!(
        wait_until(Duration::from_secs(2), || mock.close_count() == 1).await,
        "expected a clean close frame after the idle timeout: {:?}",
        mock.events()
    );

    // Clear the 2s minimum reconnect gap (measured from the original connect
    // attempt, not from the disconnect).
    tokio::time::sleep(Duration::from_millis(2200)).await;

    send_datagram(client_port, b"second").await;
    assert!(
        wait_until(Duration::from_secs(2), || mock.binary_messages().len() == 2).await,
        "expected a reconnect and delivery of the second datagram: {:?}",
        mock.events()
    );
    assert_eq!(mock.binary_messages()[1], b"second");
}
