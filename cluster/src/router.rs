//! Router: speaks Redis to clients, forwards each command to the owning node.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use micro_redis::cmd::Command;
use micro_redis::connection::Connection;
use micro_redis::{Client, Db, Frame};
use tokio::net::{TcpListener, TcpStream};

use crate::ring::Ring;
use crate::wire::{args_of, call};

/// The router's ring plus the finish time of the last coordinator fetch (guarded by an async
/// lock, so concurrent refreshes are serialised and can be rate-limited).
struct RingState {
    ring: RwLock<Arc<Ring>>,
    last_fetch: tokio::sync::Mutex<Option<Instant>>,
}

type SharedRing = Arc<RingState>;

/// Minimum spacing between two coordinator fetches.
const MIN_FETCH_GAP: Duration = Duration::from_millis(20);

/// How long a single `CLUSTER.RING` fetch may take before it's abandoned and retried.
///
/// Without a limit, a router that connects to the wrong listener hangs forever. This really happens
/// on macOS: the AirPlay Receiver listens on `*:7000`, so a router that starts before the coordinator
/// has bound `127.0.0.1:7000` connects to AirPlay, which accepts and never replies.
const FETCH_TIMEOUT: Duration = Duration::from_secs(1);

async fn fetch_ring(coordinator: &str) -> Result<Ring, String> {
    let reply = tokio::time::timeout(FETCH_TIMEOUT, call(coordinator, &["CLUSTER.RING"]))
        .await
        .map_err(|_| format!("no reply from {coordinator} within {FETCH_TIMEOUT:?}"))?;
    match reply {
        Ok(Frame::Array(items)) => {
            let args: Vec<Bytes> = items
                .into_iter()
                .filter_map(|f| if let Frame::Bulk(b) = f { Some(b) } else { None })
                .collect();
            Ring::from_args(&args)
        }
        Ok(other) => Err(format!("unexpected reply: {other:?}")),
        Err(e) => Err(e.to_string()),
    }
}

/// Fetch the coordinator's ring and adopt it iff its epoch is higher. Errors are ignored.
/// Skipped when the shared ring is already newer than `seen_epoch`, or when the previous fetch
/// (successful or not) finished less than `MIN_FETCH_GAP` ago.
async fn refresh_ring(shared: &SharedRing, coordinator: &str, seen_epoch: u64) {
    let mut last = shared.last_fetch.lock().await;
    if shared_epoch(shared) > seen_epoch {
        return;
    }
    if last.map_or(false, |t| t.elapsed() < MIN_FETCH_GAP) {
        return;
    }
    let fetched = fetch_ring(coordinator).await;
    if let Ok(ring) = fetched {
        let mut guard = shared.ring.write().unwrap_or_else(|p| p.into_inner());
        if ring.epoch > guard.epoch {
            *guard = Arc::new(ring);
        }
    }
    *last = Some(Instant::now());
}

fn shared_epoch(shared: &SharedRing) -> u64 {
    shared.ring.read().unwrap_or_else(|p| p.into_inner()).epoch
}

pub async fn run(listener: TcpListener, coordinator: String, refresh: Duration) -> io::Result<()> {
    let initial = loop {
        match fetch_ring(&coordinator).await {
            Ok(ring) => break ring,
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    };
    let shared: SharedRing = Arc::new(RingState { ring: RwLock::new(Arc::new(initial)), last_fetch: tokio::sync::Mutex::new(None) });

    {
        let shared = shared.clone();
        let coordinator = coordinator.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(refresh).await;
                let seen = shared_epoch(&shared);
                refresh_ring(&shared, &coordinator, seen).await;
            }
        });
    }

    loop {
        let (socket, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                eprintln!("accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = socket.set_nodelay(true);
        let shared = shared.clone();
        let coordinator = coordinator.clone();
        tokio::spawn(async move {
            if let Err(e) = serve(socket, shared, coordinator).await {
                if !matches!(e.kind(), io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe) {
                    eprintln!("connection error: {e}");
                }
            }
        });
    }
}

async fn serve(socket: TcpStream, shared: SharedRing, coordinator: String) -> io::Result<()> {
    let mut conn = Connection::new(socket);
    let local_db = Db::new();
    let mut nodes: HashMap<String, Client> = HashMap::new();
    loop {
        let request = match conn.read_request().await {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                conn.write_frame(&Frame::error(format!("ERR Protocol error: {e}"))).await?;
                conn.flush().await?;
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        if request == Frame::Array(vec![]) {
            continue;
        }
        let reply = handle(request, &shared, &coordinator, &local_db, &mut nodes).await;
        conn.write_frame(&reply).await?;
    }
}

async fn handle(
    request: Frame,
    shared: &SharedRing,
    coordinator: &str,
    local_db: &Db,
    nodes: &mut HashMap<String, Client>,
) -> Frame {
    let args = args_of(&request);
    let cmd = match Command::parse(request) {
        Ok(cmd) => cmd,
        Err(reply) => return reply,
    };
    // Parse succeeded, so the request was an array of bulk strings.
    let args = args.unwrap_or_default();
    match cmd {
        Command::Ping(_) | Command::Select(_) => cmd.execute(local_db),
        Command::Get(_) | Command::Set(..) | Command::Push { .. } | Command::LRange { .. } | Command::LLen(_) => {
            let key = args[1].clone();
            forward(shared, coordinator, nodes, &key, &args).await
        }
        Command::Exists(keys) => {
            let mut total = 0;
            for key in keys {
                let reply = forward(shared, coordinator, nodes, &key, &[Bytes::from_static(b"EXISTS"), key.clone()]).await;
                match reply {
                    Frame::Integer(n) => total += n,
                    Frame::Error(e) => return Frame::Error(e),
                    other => return Frame::error(format!("ERR unexpected reply from node: {other:?}")),
                }
            }
            Frame::Integer(total)
        }
    }
}

/// Send `args` to the node owning `key`, retrying through refusals and I/O
/// errors until a real reply arrives (docs/MIGRATION.md §6).
async fn forward(
    shared: &SharedRing,
    coordinator: &str,
    nodes: &mut HashMap<String, Client>,
    key: &[u8],
    args: &[Bytes],
) -> Frame {
    let mut backoff = Duration::from_millis(1);
    let max_backoff = Duration::from_millis(50);
    macro_rules! pause {
        () => {{
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(max_backoff);
        }};
    }
    loop {
        let ring = shared.ring.read().unwrap_or_else(|p| p.into_inner()).clone();
        let attempt_epoch = ring.epoch;
        let Some(owner) = ring.owner(key) else {
            refresh_ring(shared, coordinator, attempt_epoch).await;
            pause!();
            continue;
        };
        if !nodes.contains_key(owner) {
            match Client::connect(owner).await {
                Ok(c) => {
                    nodes.insert(owner.to_string(), c);
                }
                Err(_) => {
                    nodes.remove(owner);
                    refresh_ring(shared, coordinator, attempt_epoch).await;
                    pause!();
                    continue;
                }
            }
        }
        let client = nodes.get_mut(owner).expect("just inserted");
        match client.command(args.iter().cloned()).await {
            Err(_) => {
                nodes.remove(owner);
                refresh_ring(shared, coordinator, attempt_epoch).await;
                pause!();
            }
            Ok(Frame::Error(e)) if e.starts_with("MOVED ") => {
                if shared_epoch(shared) > attempt_epoch {
                    continue;
                }
                refresh_ring(shared, coordinator, attempt_epoch).await;
                if shared_epoch(shared) > attempt_epoch {
                    continue;
                }
                pause!();
            }
            Ok(Frame::Error(e)) if e == "TRYAGAIN" => {
                pause!();
                if shared_epoch(shared) == attempt_epoch {
                    refresh_ring(shared, coordinator, attempt_epoch).await;
                }
            }
            Ok(reply) => return reply,
        }
    }
}
