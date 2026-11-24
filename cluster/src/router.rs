//! Router: speaks Redis to clients, forwards each command to the owning node.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use micro_redis::cmd::Command;
use micro_redis::connection::Connection;
use micro_redis::{Client, Db, Frame};
use tokio::net::{TcpListener, TcpStream};

use crate::ring::Ring;
use crate::wire::{args_of, call};

type SharedRing = Arc<RwLock<Arc<Ring>>>;

async fn fetch_ring(coordinator: &str) -> Result<Ring, String> {
    match call(coordinator, &["CLUSTER.RING"]).await {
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

pub async fn run(listener: TcpListener, coordinator: String, refresh: Duration) -> io::Result<()> {
    let initial = loop {
        match fetch_ring(&coordinator).await {
            Ok(ring) => break ring,
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    };
    let shared: SharedRing = Arc::new(RwLock::new(Arc::new(initial)));

    {
        let shared = shared.clone();
        let coordinator = coordinator.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(refresh).await;
                if let Ok(ring) = fetch_ring(&coordinator).await {
                    let mut guard = shared.write().unwrap_or_else(|p| p.into_inner());
                    if ring.epoch > guard.epoch {
                        *guard = Arc::new(ring);
                    }
                }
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
        tokio::spawn(async move {
            if let Err(e) = serve(socket, shared).await {
                if !matches!(e.kind(), io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe) {
                    eprintln!("connection error: {e}");
                }
            }
        });
    }
}

async fn serve(socket: TcpStream, shared: SharedRing) -> io::Result<()> {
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
        let ring = shared.read().unwrap_or_else(|p| p.into_inner()).clone();
        let reply = handle(request, &ring, &local_db, &mut nodes).await;
        conn.write_frame(&reply).await?;
    }
}

async fn handle(request: Frame, ring: &Ring, local_db: &Db, nodes: &mut HashMap<String, Client>) -> Frame {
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
            forward(ring, nodes, &key, args).await
        }
        Command::Exists(keys) => {
            let mut total = 0;
            for key in keys {
                let reply = forward(ring, nodes, &key, vec![Bytes::from_static(b"EXISTS"), key.clone()]).await;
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

/// Send `args` to the node owning `key` and return its reply.
async fn forward(ring: &Ring, nodes: &mut HashMap<String, Client>, key: &[u8], args: Vec<Bytes>) -> Frame {
    let Some(addr) = ring.owner(key) else {
        return Frame::error("ERR cluster has no storage nodes");
    };
    let mut last_err = None;
    for _attempt in 0..2 {
        if !nodes.contains_key(addr) {
            match Client::connect(addr).await {
                Ok(c) => {
                    nodes.insert(addr.to_string(), c);
                }
                Err(e) => {
                    last_err = Some(e);
                    continue;
                }
            }
        }
        let client = nodes.get_mut(addr).expect("just inserted");
        match client.command(args.iter().cloned()).await {
            // TODO(migration): epoch check / refusal handling goes here
            Ok(reply) => return reply,
            Err(e) => {
                // Don't resend: the node may already have applied the command,
                // and replaying a non-idempotent write (RPUSH/LPUSH) would
                // duplicate it. Only connect failures are retried.
                nodes.remove(addr);
                last_err = Some(e);
                break;
            }
        }
    }
    let e = last_err.expect("loop ran at least once");
    Frame::error(format!("ERR node {addr} unreachable: {e}"))
}
