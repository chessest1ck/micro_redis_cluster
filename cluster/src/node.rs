//! Storage node: a micro-redis server plus ownership checks and the internal
//! `NODE.*` commands (see docs/MIGRATION.md §3, §4).

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use micro_redis::cmd::Command;
use micro_redis::connection::Connection;
use micro_redis::db::Value;
use micro_redis::{Db, Frame};
use std::collections::VecDeque;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

use crate::ring::Ring;
use crate::wire::args_of;

/// Counts write commands that were applied but whose reply is not yet flushed.
pub struct InFlight {
    count: AtomicUsize,
    notify: Notify,
}

impl InFlight {
    pub fn new() -> InFlight {
        InFlight { count: AtomicUsize::new(0), notify: Notify::new() }
    }
}

impl Default for InFlight {
    fn default() -> Self {
        InFlight::new()
    }
}

/// RAII token for one in-flight write; dropping it decrements the counter.
struct WriteGuard(Arc<InFlight>);

impl WriteGuard {
    /// Must be called while holding the outer state lock.
    fn new(tracker: Arc<InFlight>) -> WriteGuard {
        tracker.count.fetch_add(1, SeqCst);
        WriteGuard(tracker)
    }
}

impl Drop for WriteGuard {
    fn drop(&mut self) {
        if self.0.count.fetch_sub(1, SeqCst) == 1 {
            self.0.notify.notify_waiters();
        }
    }
}

/// Wait until the tracker's count reaches zero.
async fn drain(old: &InFlight) {
    loop {
        let notified = old.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if old.count.load(SeqCst) == 0 {
            break;
        }
        notified.await;
    }
}

struct NodeState {
    me: Option<String>,
    ring: Option<Ring>,
    pending: Option<Ring>,
    inflight: Arc<InFlight>,
}

#[derive(Clone)]
pub struct Node {
    state: Arc<Mutex<NodeState>>,
    db: Db,
}

enum Decision {
    Serve,
    Moved(u64),
    TryAgain,
}

fn owns(ring: &Option<Ring>, me: &Option<String>, key: &[u8]) -> bool {
    match (ring, me) {
        (Some(r), Some(me)) => r.owner(key) == Some(me.as_str()),
        _ => false,
    }
}

fn decide(st: &NodeState, key: &[u8]) -> Decision {
    let epoch = st.ring.as_ref().map_or(0, |r| r.epoch);
    match (&st.ring, &st.pending) {
        (None, None) => Decision::TryAgain,
        (_, None) => {
            if owns(&st.ring, &st.me, key) {
                Decision::Serve
            } else {
                Decision::Moved(epoch)
            }
        }
        (_, Some(_)) => {
            let cur = owns(&st.ring, &st.me, key);
            let new = owns(&st.pending, &st.me, key);
            match (cur, new) {
                (true, true) => Decision::Serve,
                (true, false) | (false, true) => Decision::TryAgain,
                (false, false) => Decision::Moved(epoch),
            }
        }
    }
}

impl Node {
    fn new(db: Db) -> Node {
        Node {
            state: Arc::new(Mutex::new(NodeState {
                me: None,
                ring: None,
                pending: None,
                inflight: Arc::new(InFlight::new()),
            })),
            db,
        }
    }

    fn lock(&self) -> MutexGuard<'_, NodeState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
}

pub async fn run(listener: TcpListener, db: Db) -> io::Result<()> {
    let node = Node::new(db);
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
        let node = node.clone();
        tokio::spawn(async move {
            if let Err(e) = serve(socket, node).await {
                if !matches!(e.kind(), io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe) {
                    eprintln!("connection error: {e}");
                }
            }
        });
    }
}

async fn serve(socket: TcpStream, node: Node) -> io::Result<()> {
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
        if let Some(args) = args_of(&request) {
            if let Some(name) = args.first() {
                let lower = String::from_utf8_lossy(name).to_ascii_lowercase();
                if lower.starts_with("node.") {
                    let reply = internal(&node, &lower, &args).await;
                    conn.write_frame(&reply).await?;
                    continue;
                }
            }
        }
        let cmd = match Command::parse(request) {
            Ok(cmd) => cmd,
            Err(reply) => {
                conn.write_frame(&reply).await?;
                continue;
            }
        };
        let (reply, guard) = data_command(&node, cmd);
        conn.write_frame(&reply).await?;
        if guard.is_some() {
            conn.flush().await?;
        }
        drop(guard);
    }
}

/// Ownership check and execution in one outer-lock critical section.
fn data_command(node: &Node, cmd: Command) -> (Frame, Option<WriteGuard>) {
    let (key, is_write): (Bytes, bool) = match &cmd {
        Command::Ping(_) | Command::Select(_) => return (cmd.execute(&node.db), None),
        Command::Get(k) => (k.clone(), false),
        Command::Set(k, _) => (k.clone(), true),
        Command::Push { key, .. } => (key.clone(), true),
        Command::LRange { key, .. } => (key.clone(), false),
        Command::LLen(k) => (k.clone(), false),
        Command::Exists(keys) => {
            if keys.len() != 1 {
                return (Frame::error("ERR EXISTS on a node takes one key"), None);
            }
            (keys[0].clone(), false)
        }
    };
    let st = node.lock();
    match decide(&st, &key) {
        Decision::Serve => {
            let guard = if is_write { Some(WriteGuard::new(st.inflight.clone())) } else { None };
            let reply = cmd.execute(&node.db);
            drop(st);
            (reply, guard)
        }
        Decision::Moved(e) => (Frame::error(format!("MOVED {e}")), None),
        Decision::TryAgain => (Frame::error("TRYAGAIN"), None),
    }
}

fn parse_me_ring(args: &[Bytes]) -> Result<(String, Ring), Frame> {
    if args.len() < 4 {
        return Err(Frame::error(format!(
            "ERR wrong number of arguments for '{}' command",
            String::from_utf8_lossy(&args[0]).to_ascii_lowercase()
        )));
    }
    let me = String::from_utf8(args[1].to_vec()).map_err(|_| Frame::error("ERR address is not utf-8"))?;
    let ring = Ring::from_args(&args[2..]).map_err(|e| Frame::error(format!("ERR {e}")))?;
    Ok((me, ring))
}

async fn internal(node: &Node, name: &str, args: &[Bytes]) -> Frame {
    match name {
        "node.dbsize" if args.len() == 1 => Frame::Integer(node.db.with_data(|m| m.len() as i64)),
        "node.setring" => {
            let (me, new) = match parse_me_ring(args) {
                Ok(x) => x,
                Err(e) => return e,
            };
            let mut st = node.lock();
            st.me = Some(me);
            if st.pending.is_none() && st.ring.as_ref().map_or(true, |r| r.epoch < new.epoch) {
                st.ring = Some(new);
            }
            Frame::ok()
        }
        "node.prepare" => {
            let (me, new) = match parse_me_ring(args) {
                Ok(x) => x,
                Err(e) => return e,
            };
            let old = {
                let mut st = node.lock();
                st.me = Some(me);
                if st.ring.as_ref().map_or(false, |r| r.epoch >= new.epoch)
                    || st.pending.as_ref().map_or(false, |p| p.epoch == new.epoch)
                {
                    return Frame::ok();
                }
                if st.pending.is_some() {
                    return Frame::error("ERR prepare while another change is pending");
                }
                st.pending = Some(new);
                std::mem::replace(&mut st.inflight, Arc::new(InFlight::new()))
            };
            drain(&old).await;
            Frame::ok()
        }
        "node.commit" if args.len() == 2 => {
            let Some(epoch) = String::from_utf8_lossy(&args[1]).parse::<u64>().ok() else {
                return Frame::error("ERR bad epoch");
            };
            let mut st = node.lock();
            if st.ring.as_ref().map_or(false, |r| r.epoch >= epoch) {
                return Frame::ok();
            }
            if st.pending.as_ref().map_or(false, |p| p.epoch == epoch) {
                let pending = st.pending.take();
                let me = st.me.clone();
                let pending_opt = pending;
                node.db.with_data(|m| m.retain(|k, _| owns(&pending_opt, &me, k)));
                st.ring = pending_opt;
                return Frame::ok();
            }
            Frame::error(format!("ERR commit for epoch {epoch} without matching prepare"))
        }
        "node.dump" if args.len() == 1 => {
            let moving: Vec<(Bytes, Value)> = {
                let st = node.lock();
                let Some(pending) = &st.pending else {
                    return Frame::error("ERR dump without pending change");
                };
                let me = &st.me;
                let ring = &st.ring;
                let pending = Some(pending.clone());
                node.db.with_data(|m| {
                    m.iter()
                        .filter(|(k, _)| owns(ring, me, k) && !owns(&pending, me, k))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect()
                })
            };
            Frame::Array(
                moving
                    .into_iter()
                    .map(|(k, v)| match v {
                        Value::Str(s) => Frame::Array(vec![Frame::Bulk(k), Frame::bulk("s"), Frame::Bulk(s)]),
                        Value::List(items) => {
                            let mut e = vec![Frame::Bulk(k), Frame::bulk("l")];
                            e.extend(items.into_iter().map(Frame::Bulk));
                            Frame::Array(e)
                        }
                    })
                    .collect(),
            )
        }
        "node.import" if args.len() >= 2 => import(node, args),
        "node.state" if args.len() == 1 => {
            let st = node.lock();
            Frame::Array(vec![
                Frame::bulk(st.me.clone().unwrap_or_default()),
                Frame::bulk(st.ring.as_ref().map_or(0, |r| r.epoch).to_string()),
                Frame::bulk(st.pending.as_ref().map_or(0, |p| p.epoch).to_string()),
            ])
        }
        "node.dbsize" | "node.commit" | "node.state" | "node.dump" | "node.import" => {
            Frame::error(format!("ERR wrong number of arguments for '{name}' command"))
        }
        _ => Frame::error(format!("ERR unknown command '{name}'")),
    }
}

/// `NODE.IMPORT <epoch> <entries…>`; see docs/MIGRATION.md §4.
fn import(node: &Node, args: &[Bytes]) -> Frame {
    let bad = || Frame::error("ERR bad import framing");
    let Some(epoch) = String::from_utf8_lossy(&args[1]).parse::<u64>().ok() else {
        return Frame::error("ERR bad epoch");
    };
    let mut entries: Vec<(Bytes, Value)> = Vec::new();
    let mut i = 2;
    while i < args.len() {
        let Some(tag) = args.get(i + 1) else { return bad() };
        match tag.as_ref() {
            b"s" => {
                let Some(v) = args.get(i + 2) else { return bad() };
                entries.push((args[i].clone(), Value::Str(v.clone())));
                i += 3;
            }
            b"l" => {
                let Some(n) = args.get(i + 2).and_then(|n| String::from_utf8_lossy(n).parse::<usize>().ok()) else {
                    return bad();
                };
                let start = i + 3;
                let Some(end) = start.checked_add(n).filter(|e| *e <= args.len()) else {
                    return bad();
                };
                let list: VecDeque<Bytes> = args[start..end].iter().cloned().collect();
                entries.push((args[i].clone(), Value::List(list)));
                i = end;
            }
            _ => return bad(),
        }
    }
    let st = node.lock();
    if st.pending.as_ref().map(|p| p.epoch) != Some(epoch) {
        return Frame::error(format!("ERR import for epoch {epoch} without matching prepare"));
    }
    if !entries.iter().all(|(k, _)| owns(&st.pending, &st.me, k)) {
        return Frame::error("ERR import of key not owned under pending ring");
    }
    let count = entries.len() as i64;
    node.db.with_data(|m| {
        for (k, v) in entries {
            m.insert(k, v);
        }
    });
    Frame::Integer(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn drain_waits_for_inflight_writes() {
        let tracker = Arc::new(InFlight::new());
        let guard = WriteGuard::new(tracker.clone());
        let t2 = tracker.clone();
        let handle = tokio::spawn(async move { drain(&t2).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!handle.is_finished(), "drain finished while a write was in flight");
        drop(guard);
        tokio::time::timeout(Duration::from_secs(1), handle).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn drain_returns_at_once_when_idle() {
        let tracker = InFlight::new();
        tokio::time::timeout(Duration::from_millis(200), drain(&tracker)).await.unwrap();
    }
}
