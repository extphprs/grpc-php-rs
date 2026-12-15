//! HTTP/2 frame-counting proxies for keepalive tests:
//! `:50053` normal, `:50054` drops server PING ACKs, `:50055` STATS/RESET control.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const H2_CLIENT_PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_PING: u8 = 0x06;
const FLAG_ACK: u8 = 0x01;

#[derive(Default)]
pub struct ProxyStats {
    connections: AtomicU64,
    client_pings: AtomicU64,
    dropped_ping_acks: AtomicU64,
}

impl ProxyStats {
    fn reset(&self) {
        self.connections.store(0, Ordering::SeqCst);
        self.client_pings.store(0, Ordering::SeqCst);
        self.dropped_ping_acks.store(0, Ordering::SeqCst);
    }

    fn to_json(&self) -> String {
        format!(
            "{{\"connections\":{},\"client_pings\":{},\"dropped_ping_acks\":{}}}",
            self.connections.load(Ordering::SeqCst),
            self.client_pings.load(Ordering::SeqCst),
            self.dropped_ping_acks.load(Ordering::SeqCst),
        )
    }
}

pub struct SpyState {
    normal: ProxyStats,
    blackhole: ProxyStats,
}

impl SpyState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            normal: ProxyStats::default(),
            blackhole: ProxyStats::default(),
        })
    }
}

async fn handle_proxy_conn(
    client: TcpStream,
    upstream_addr: SocketAddr,
    stats: Arc<SpyState>,
    blackhole: bool,
) {
    let counter = if blackhole {
        &stats.blackhole
    } else {
        &stats.normal
    };
    counter.connections.fetch_add(1, Ordering::SeqCst);

    let Ok(upstream) = TcpStream::connect(upstream_addr).await else {
        return;
    };
    let _ = client.set_nodelay(true);
    let _ = upstream.set_nodelay(true);

    let (mut cli_r, mut cli_w) = client.into_split();
    let (mut up_r, mut up_w) = upstream.into_split();

    let c2u = async {
        let mut preface = [0u8; 24];
        if cli_r.read_exact(&mut preface).await.is_err() {
            return;
        }
        if preface != *H2_CLIENT_PREFACE {
            return;
        }
        if up_w.write_all(&preface).await.is_err() || up_w.flush().await.is_err() {
            return;
        }

        let mut hdr = [0u8; 9];
        let mut payload = Vec::new();
        loop {
            if cli_r.read_exact(&mut hdr).await.is_err() {
                break;
            }
            let len = ((hdr[0] as usize) << 16) | ((hdr[1] as usize) << 8) | (hdr[2] as usize);
            let ftype = hdr[3];
            let flags = hdr[4];
            payload.resize(len, 0);
            if len > 0 && cli_r.read_exact(&mut payload).await.is_err() {
                break;
            }
            if ftype == FRAME_PING && (flags & FLAG_ACK) == 0 {
                counter.client_pings.fetch_add(1, Ordering::SeqCst);
            }
            if up_w.write_all(&hdr).await.is_err() {
                break;
            }
            if len > 0 && up_w.write_all(&payload).await.is_err() {
                break;
            }
            if up_w.flush().await.is_err() {
                break;
            }
        }
    };

    let u2c = async {
        let mut hdr = [0u8; 9];
        let mut payload = Vec::new();
        loop {
            if up_r.read_exact(&mut hdr).await.is_err() {
                break;
            }
            let len = ((hdr[0] as usize) << 16) | ((hdr[1] as usize) << 8) | (hdr[2] as usize);
            let ftype = hdr[3];
            let flags = hdr[4];
            payload.resize(len, 0);
            if len > 0 && up_r.read_exact(&mut payload).await.is_err() {
                break;
            }
            if blackhole && ftype == FRAME_PING && (flags & FLAG_ACK) != 0 {
                counter.dropped_ping_acks.fetch_add(1, Ordering::SeqCst);
                continue;
            }
            if cli_w.write_all(&hdr).await.is_err() {
                break;
            }
            if len > 0 && cli_w.write_all(&payload).await.is_err() {
                break;
            }
            if cli_w.flush().await.is_err() {
                break;
            }
        }
    };

    tokio::select! {
        _ = c2u => {}
        _ = u2c => {}
    }
}

async fn run_proxy(
    listen_addr: SocketAddr,
    upstream_addr: SocketAddr,
    stats: Arc<SpyState>,
    blackhole: bool,
) -> std::io::Result<()> {
    let listener = TcpListener::bind(listen_addr).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let stats = Arc::clone(&stats);
        tokio::spawn(handle_proxy_conn(stream, upstream_addr, stats, blackhole));
    }
}

async fn run_control(listen_addr: SocketAddr, stats: Arc<SpyState>) -> std::io::Result<()> {
    let listener = TcpListener::bind(listen_addr).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let stats = Arc::clone(&stats);
        tokio::spawn(async move {
            let (reader, mut writer) = stream.into_split();
            let mut reader = BufReader::new(reader);
            let mut line = String::new();
            if reader.read_line(&mut line).await.is_err() {
                return;
            }
            let cmd = line.trim();
            let reply = if cmd == "RESET" {
                stats.normal.reset();
                stats.blackhole.reset();
                "OK\n".to_string()
            } else {
                format!(
                    "{{\"normal\":{},\"blackhole\":{}}}\n",
                    stats.normal.to_json(),
                    stats.blackhole.to_json(),
                )
            };
            let _ = writer.write_all(reply.as_bytes()).await;
            let _ = writer.shutdown().await;
        });
    }
}

pub async fn serve(
    normal_addr: SocketAddr,
    blackhole_addr: SocketAddr,
    control_addr: SocketAddr,
    upstream_addr: SocketAddr,
) -> std::io::Result<()> {
    let state = SpyState::new();
    tokio::try_join!(
        run_proxy(normal_addr, upstream_addr, Arc::clone(&state), false),
        run_proxy(blackhole_addr, upstream_addr, Arc::clone(&state), true),
        run_control(control_addr, state),
    )?;
    Ok(())
}
