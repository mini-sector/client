# mini-sector client

This is the capture binary that runs on your PC: it forwards your game's telemetry packets, unmodified, to a mini-sector gateway session — nothing else is read or sent.

## Usage

```
mini-sector-client --gateway-url wss://gateway.dev.f1.ben-thornton.com --session-id abc123xy
```

| Flag | Env | Default |
|---|---|---|
| `--gateway-url` | `GATEWAY_URL` | required |
| `--session-id` | `SESSION_ID` | random per run |
| `--udp-port` | `UDP_PORT` | `20777` |
| `--idle-timeout-secs` | `IDLE_TIMEOUT_SECS` | `45` |

Point your game's telemetry UDP output at `127.0.0.1:<udp-port>`. The client connects to the gateway on the first datagram it sees and disconnects after `idle-timeout-secs` of silence, reconnecting whenever telemetry resumes.

## Installers

Not yet — for now, build from source with `cargo build --release`. Packaged installers are planned for a later milestone.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
