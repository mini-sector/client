// Not every test binary that includes this module uses every helper here.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

/// A single event observed by the mock gateway on an accepted connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatewayEvent {
    Binary(Vec<u8>),
    Close,
}

/// A minimal WebSocket server standing in for the real gateway's ingest
/// endpoint. Records every binary message and close frame it receives so
/// tests can assert on them.
pub struct MockGateway {
    port: u16,
    events: Arc<Mutex<Vec<GatewayEvent>>>,
    accept_task: JoinHandle<()>,
    conn_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl MockGateway {
    /// Starts a mock gateway on an OS-assigned ephemeral port.
    pub async fn start() -> Self {
        Self::start_on_port(0).await
    }

    /// Starts (or restarts) a mock gateway bound to a specific port. Pass `0`
    /// to let the OS assign an ephemeral port.
    ///
    /// Rebinding a just-killed port can transiently race the OS releasing it
    /// (especially on Windows), so this retries on `AddrInUse` for a bit
    /// before giving up.
    pub async fn start_on_port(port: u16) -> Self {
        let bind_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let listener = loop {
            match TcpListener::bind(("127.0.0.1", port)).await {
                Ok(listener) => break listener,
                Err(e)
                    if e.kind() == std::io::ErrorKind::AddrInUse
                        && std::time::Instant::now() < bind_deadline =>
                {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                Err(e) => panic!("bind mock gateway listener on port {port}: {e}"),
            }
        };
        let bound_port = listener.local_addr().expect("local_addr").port();

        let events: Arc<Mutex<Vec<GatewayEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let conn_tasks: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));
        let task_events = events.clone();
        let task_conn_tasks = conn_tasks.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                let (stream, _) = match listener.accept().await {
                    Ok(pair) => pair,
                    Err(_) => return,
                };
                let conn_events = task_events.clone();
                let conn_task = tokio::spawn(async move {
                    let ws = match tokio_tungstenite::accept_async(stream).await {
                        Ok(ws) => ws,
                        Err(_) => return,
                    };
                    let (_write, mut read) = ws.split();
                    while let Some(msg) = read.next().await {
                        match msg {
                            Ok(Message::Binary(data)) => {
                                conn_events
                                    .lock()
                                    .unwrap()
                                    .push(GatewayEvent::Binary(data.to_vec()));
                            }
                            Ok(Message::Close(_)) => {
                                conn_events.lock().unwrap().push(GatewayEvent::Close);
                                break;
                            }
                            Ok(_) => {}
                            Err(_) => break,
                        }
                    }
                });
                task_conn_tasks.lock().unwrap().push(conn_task);
            }
        });

        MockGateway {
            port: bound_port,
            events,
            accept_task,
            conn_tasks,
        }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn url(&self) -> String {
        format!("ws://127.0.0.1:{}", self.port)
    }

    pub fn events(&self) -> Vec<GatewayEvent> {
        self.events.lock().unwrap().clone()
    }

    pub fn binary_messages(&self) -> Vec<Vec<u8>> {
        self.events()
            .into_iter()
            .filter_map(|e| match e {
                GatewayEvent::Binary(b) => Some(b),
                GatewayEvent::Close => None,
            })
            .collect()
    }

    pub fn close_count(&self) -> usize {
        self.events()
            .iter()
            .filter(|e| matches!(e, GatewayEvent::Close))
            .count()
    }

    /// Kills the listener and every accepted connection (simulating the
    /// gateway process disappearing outright), returning the port it was
    /// bound to so a fresh mock can later restart on it.
    pub async fn kill(self) -> u16 {
        self.accept_task.abort();
        let _ = self.accept_task.await;
        let conn_tasks: Vec<_> = self.conn_tasks.lock().unwrap().drain(..).collect();
        for task in conn_tasks {
            task.abort();
            let _ = task.await;
        }
        self.port
    }
}

/// Binds a UDP socket for `serve` to listen on, returning it with its port.
pub async fn bind_client_udp() -> (tokio::net::UdpSocket, u16) {
    let socket = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind client udp socket");
    let port = socket.local_addr().expect("local_addr").port();
    (socket, port)
}

/// Sends a single UDP datagram to the client's listening port.
pub async fn send_datagram(client_port: u16, data: &[u8]) {
    let sender = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind sender udp socket");
    sender
        .send_to(data, ("127.0.0.1", client_port))
        .await
        .expect("send datagram");
}

/// Polls `f` until it returns `true` or `timeout` elapses, sleeping briefly
/// between attempts. Used to await async side effects (message delivery,
/// reconnects) without hardcoding a single sleep duration.
pub async fn wait_until<F: Fn() -> bool>(timeout: std::time::Duration, f: F) -> bool {
    let start = std::time::Instant::now();
    while start.elapsed() < timeout {
        if f() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    f()
}
