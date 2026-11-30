//! Coordinator: holds the ring, answers `CLUSTER.*` commands and runs
//! membership changes (see docs/MIGRATION.md §4, §5, §11).

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use micro_redis::connection::Connection;
use micro_redis::{Client, Frame};
use tokio::net::{TcpListener, TcpStream};

use crate::ring::Ring;
use crate::wire::{args_of, call, call_bytes};

const IMPORT_BATCH: usize = 256;

#[derive(Clone)]
struct Shared {
    ring: Arc<Mutex<Ring>>,
    progress: Arc<Mutex<Option<Progress>>>,
    change_lock: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Clone)]
pub struct Progress {
    /// "add" | "remove"
    pub kind: String,
    /// The node being added or removed.
    pub node: String,
    pub from_epoch: u64,
    pub to_epoch: u64,
    pub new_ring: Ring,
    /// "prepare" | "copy" | "commit" | "failed: <msg>"
    pub phase: String,
    pub keys_total: u64,
    pub keys_copied: u64,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

pub async fn run(listener: TcpListener, ring: Ring) -> io::Result<()> {
    let change_lock = Arc::new(tokio::sync::Mutex::new(()));
    // Held until every initial node has been configured; membership changes
    // (Task 3) take the same lock, so they queue behind start-up.
    let guard = change_lock.clone().lock_owned().await;
    let initial = ring.clone();
    tokio::spawn(async move {
        for addr in &initial.nodes {
            let mut args = vec!["NODE.SETRING".to_string(), addr.clone()];
            args.extend(initial.to_args());
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            loop {
                if let Ok(Frame::Simple(s)) = call(addr, &args).await {
                    if s == "OK" {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
        drop(guard);
    });
    run_shared(listener, Arc::new(Mutex::new(ring)), change_lock).await
}

/// Serve `CLUSTER.*` commands over a shared ring. Does not configure nodes.
pub async fn run_shared(
    listener: TcpListener,
    ring: Arc<Mutex<Ring>>,
    change_lock: Arc<tokio::sync::Mutex<()>>,
) -> io::Result<()> {
    let shared = Shared { ring, progress: Arc::new(Mutex::new(None)), change_lock };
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

async fn serve(socket: TcpStream, shared: Shared) -> io::Result<()> {
    let mut conn = Connection::new(socket);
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
        let reply = handle(&request, &shared).await;
        conn.write_frame(&reply).await?;
    }
}

async fn handle(request: &Frame, shared: &Shared) -> Frame {
    let Some(args) = args_of(request) else {
        return Frame::error("ERR Protocol error: expected an array of bulk strings");
    };
    let Some(name) = args.first() else {
        return Frame::error("ERR empty command");
    };
    let name = String::from_utf8_lossy(name).to_ascii_lowercase();
    match name.as_str() {
        "ping" => Frame::Simple("PONG".into()),
        "cluster.ring" => {
            let snapshot = lock(&shared.ring).clone();
            Frame::Array(snapshot.to_args().into_iter().map(Frame::bulk).collect())
        }
        "cluster.status" => Frame::bulk(status(shared).await),
        "cluster.addnode" | "cluster.removenode" => {
            if args.len() != 2 {
                return Frame::error(format!("ERR wrong number of arguments for '{name}' command"));
            }
            let kind = if name == "cluster.addnode" { "add" } else { "remove" };
            let addr = String::from_utf8_lossy(&args[1]).into_owned();
            let guard = shared.change_lock.clone().lock_owned().await;
            let (tx, rx) = tokio::sync::oneshot::channel();
            let shared = shared.clone();
            tokio::spawn(async move {
                let r = run_change(shared, kind, addr).await;
                drop(guard);
                let _ = tx.send(r);
            });
            match rx.await {
                Ok(Ok(())) => Frame::ok(),
                Ok(Err(msg)) => Frame::error(msg),
                Err(_) => Frame::error("ERR change task died"),
            }
        }
        _ => Frame::error(format!("ERR unknown command '{name}'")),
    }
}

async fn status(shared: &Shared) -> String {
    let ring = lock(&shared.ring).clone();
    let progress = lock(&shared.progress).clone();
    let change = match &progress {
        None => "none".to_string(),
        Some(p) => {
            let phase = if p.phase == "copy" {
                format!("copy {}/{}", p.keys_copied, p.keys_total)
            } else {
                p.phase.clone()
            };
            format!("{} {} (epoch {} -> {}), phase: {}", p.kind, p.node, p.from_epoch, p.to_epoch, phase)
        }
    };
    let mut out = format!(
        "epoch: {}\nvnodes: {}\nchange: {}\nnodes: {}\n",
        ring.epoch,
        ring.vnodes,
        change,
        ring.nodes.len()
    );
    let mut listed: Vec<(String, &str)> = ring.nodes.iter().map(|n| (n.clone(), "")).collect();
    if let Some(p) = &progress {
        for n in &p.new_ring.nodes {
            if !ring.nodes.contains(n) {
                listed.push((n.clone(), " (joining)"));
            }
        }
        for (n, tag) in listed.iter_mut() {
            if !p.new_ring.nodes.contains(n) {
                *tag = " (leaving)";
            }
        }
    }
    for (addr, tag) in &listed {
        let reply = tokio::time::timeout(Duration::from_secs(2), call(addr, &["NODE.DBSIZE"])).await;
        let keys = match reply {
            Ok(Ok(Frame::Integer(n))) => n.to_string(),
            _ => "unreachable".to_string(),
        };
        out.push_str(&format!("  {addr}  keys={keys}{tag}\n"));
    }
    if progress.is_some() {
        out.push_str("note: key counts may double-count keys that are being moved\n");
    }
    out
}

fn bulks(args: &[&str]) -> Vec<Bytes> {
    args.iter().map(|a| Bytes::copy_from_slice(a.as_bytes())).collect()
}

/// Send one message, retrying forever on I/O errors (messages are idempotent).
async fn send(clients: &mut HashMap<String, Client>, addr: &str, args: Vec<Bytes>) -> Frame {
    loop {
        if !clients.contains_key(addr) {
            match Client::connect(addr).await {
                Ok(c) => {
                    clients.insert(addr.to_string(), c);
                }
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            }
        }
        match call_bytes(clients.get_mut(addr).unwrap(), args.clone()).await {
            Ok(frame) => return frame,
            Err(_) => {
                clients.remove(addr);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Record a protocol failure and build the error returned to the caller.
fn fail(shared: &Shared, msg: String) -> String {
    eprintln!("change failed: {msg}");
    if let Some(p) = lock(&shared.progress).as_mut() {
        p.phase = format!("failed: {msg}");
    }
    format!("ERR change failed: {msg}")
}

fn set_phase(shared: &Shared, phase: &str) {
    if let Some(p) = lock(&shared.progress).as_mut() {
        p.phase = phase.to_string();
    }
}

/// Send `args` to every node in `targets`; each must reply `OK`.
async fn send_all_ok(
    shared: &Shared,
    clients: &mut HashMap<String, Client>,
    targets: &[String],
    args: Vec<Bytes>,
) -> Result<(), String> {
    for n in targets {
        let reply = send(clients, n, args.clone()).await;
        if reply != Frame::ok() {
            let what = String::from_utf8_lossy(&args[0]).into_owned();
            return Err(fail(shared, format!("{what} to {n} replied {reply:?}")));
        }
    }
    Ok(())
}

/// One membership change, exactly docs/MIGRATION.md §5.
async fn run_change(shared: Shared, kind: &'static str, addr: String) -> Result<(), String> {
    let r = lock(&shared.ring).clone();

    // Validate before touching any node.
    if kind == "add" {
        if r.nodes.contains(&addr) {
            return Err(format!("ERR node {addr} is already a member"));
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        let size = loop {
            if let Ok(Ok(Frame::Integer(n))) =
                tokio::time::timeout(Duration::from_secs(2), call(&addr, &["NODE.DBSIZE"])).await
            {
                break n;
            }
            if Instant::now() >= deadline {
                return Err(format!("ERR cannot reach {addr}"));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        if size != 0 {
            return Err(format!("ERR node {addr} is not empty"));
        }
    } else {
        if !r.nodes.contains(&addr) {
            return Err(format!("ERR node {addr} is not a member"));
        }
        if r.nodes.len() <= 1 {
            return Err("ERR cannot remove the last node".to_string());
        }
    }

    let r2 = if kind == "add" { r.with_node(&addr) } else { r.without_node(&addr) };
    *lock(&shared.progress) = Some(Progress {
        kind: kind.to_string(),
        node: addr.clone(),
        from_epoch: r.epoch,
        to_epoch: r2.epoch,
        new_ring: r2.clone(),
        phase: "prepare".to_string(),
        keys_total: 0,
        keys_copied: 0,
    });

    let mut all = r.nodes.clone();
    for n in &r2.nodes {
        if !all.contains(n) {
            all.push(n.clone());
        }
    }
    let (gaining, losing): (Vec<String>, Vec<String>) = if kind == "add" {
        (vec![addr.clone()], r.nodes.clone())
    } else {
        (r2.nodes.clone(), vec![addr.clone()])
    };
    let mut clients: HashMap<String, Client> = HashMap::new();

    // Step 1: PREPARE everywhere.
    for n in &all {
        let mut args = vec!["NODE.PREPARE".to_string(), n.clone()];
        args.extend(r2.to_args());
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        send_all_ok(&shared, &mut clients, std::slice::from_ref(n), bulks(&args)).await?;
    }

    // Step 2: DUMP the old owners, IMPORT into the new ones.
    set_phase(&shared, "copy");
    let mut by_dest: HashMap<String, Vec<Vec<Bytes>>> = HashMap::new();
    let mut total = 0u64;
    for n in &r.nodes {
        let reply = send(&mut clients, n, bulks(&["NODE.DUMP"])).await;
        let Frame::Array(entries) = reply else {
            return Err(fail(&shared, format!("NODE.DUMP on {n} replied {reply:?}")));
        };
        for entry in entries {
            let Some(parts) = args_of(&entry).filter(|p| p.len() >= 3) else {
                return Err(fail(&shared, format!("NODE.DUMP on {n} returned a malformed entry")));
            };
            let Some(dest) = r2.owner(&parts[0]) else {
                return Err(fail(&shared, "new ring has no owner".to_string()));
            };
            let flat = if parts[1].as_ref() == b"l" {
                let mut f = vec![parts[0].clone(), parts[1].clone(), Bytes::from((parts.len() - 2).to_string())];
                f.extend(parts[2..].iter().cloned());
                f
            } else {
                parts
            };
            by_dest.entry(dest.to_string()).or_default().push(flat);
            total += 1;
        }
    }
    if let Some(p) = lock(&shared.progress).as_mut() {
        p.keys_total = total;
    }
    let mut dests: Vec<&String> = by_dest.keys().collect();
    dests.sort();
    for dest in dests {
        for batch in by_dest[dest].chunks(IMPORT_BATCH) {
            let mut args = vec![Bytes::from("NODE.IMPORT"), Bytes::from(r2.epoch.to_string())];
            for e in batch {
                args.extend(e.iter().cloned());
            }
            let reply = send(&mut clients, dest, args).await;
            if reply != Frame::Integer(batch.len() as i64) {
                return Err(fail(&shared, format!("NODE.IMPORT to {dest} replied {reply:?}")));
            }
            if let Some(p) = lock(&shared.progress).as_mut() {
                p.keys_copied += batch.len() as u64;
            }
        }
    }

    // Step 3: gaining set commits and starts serving.
    set_phase(&shared, "commit");
    let commit = bulks(&["NODE.COMMIT", &r2.epoch.to_string()]);
    send_all_ok(&shared, &mut clients, &gaining, commit.clone()).await?;
    // Step 4: publish R'.
    *lock(&shared.ring) = r2.clone();
    // Step 5: losing set commits, deletes moved keys.
    send_all_ok(&shared, &mut clients, &losing, commit).await?;
    // Step 6.
    *lock(&shared.progress) = None;
    Ok(())
}
