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
use std::collections::HashMap;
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
    /// The tracker swapped out by the current PREPARE (so a repeated PREPARE can wait on it too).
    draining: Option<Arc<InFlight>>,
    /// Names of the keys that move away, built by the first NODE.DUMP of a change.
    dump: Option<Arc<Vec<Bytes>>>,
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
                draining: None,
                dump: None,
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
            if st.pending.is_some() {
                return Frame::error("ERR setring while a change is pending");
            }
            if let Some(cur) = &st.ring {
                if cur.epoch > new.epoch {
                    return Frame::error(format!("ERR stale ring: node is at epoch {}", cur.epoch));
                }
                if cur.epoch == new.epoch {
                    return if *cur == new && st.me.as_deref() == Some(me.as_str()) {
                        Frame::ok()
                    } else {
                        Frame::error(format!("ERR different ring for epoch {}", new.epoch))
                    };
                }
            }
            st.me = Some(me);
            st.ring = Some(new);
            Frame::ok()
        }
        "node.prepare" => {
            let (me, new) = match parse_me_ring(args) {
                Ok(x) => x,
                Err(e) => return e,
            };
            let old = {
                let mut st = node.lock();
                let same_me = st.me.as_deref() == Some(me.as_str());
                if let Some(cur) = &st.ring {
                    if cur.epoch > new.epoch {
                        return Frame::error(format!("ERR stale prepare: node is at epoch {}", cur.epoch));
                    }
                    if cur.epoch == new.epoch {
                        return if *cur == new && same_me {
                            Frame::ok()
                        } else {
                            Frame::error(format!("ERR different ring for epoch {}", new.epoch))
                        };
                    }
                }
                if let Some(p) = &st.pending {
                    if p.epoch != new.epoch {
                        return Frame::error("ERR prepare while another change is pending");
                    }
                    if *p != new || !same_me {
                        return Frame::error(format!("ERR different ring for epoch {}", new.epoch));
                    }
                    match st.draining.clone() {
                        Some(d) => d,
                        None => return Frame::ok(),
                    }
                } else {
                    st.me = Some(me);
                    st.pending = Some(new);
                    st.dump = None;
                    let old = std::mem::replace(&mut st.inflight, Arc::new(InFlight::new()));
                    st.draining = Some(old.clone());
                    old
                }
            };
            drain(&old).await;
            Frame::ok()
        }
        "node.commit" if args.len() == 2 => {
            let Some(epoch) = String::from_utf8_lossy(&args[1]).parse::<u64>().ok() else {
                return Frame::error("ERR bad epoch");
            };
            let mut st = node.lock();
            if let Some(cur) = st.ring.as_ref().map(|r| r.epoch) {
                if cur == epoch {
                    return Frame::ok();
                }
                if cur > epoch {
                    return Frame::error(format!("ERR stale commit: node is at epoch {cur}"));
                }
            }
            if st.pending.as_ref().map_or(false, |p| p.epoch == epoch) {
                let pending = st.pending.take();
                let me = st.me.clone();
                // Dumped keys are exactly the ones to delete; without a dump, scan for them.
                match st.dump.take() {
                    Some(names) => node.db.with_data(|m| {
                        for k in names.iter() {
                            m.remove(k);
                        }
                    }),
                    None => node.db.with_data(|m| m.retain(|k, _| owns(&pending, &me, k))),
                }
                st.ring = pending;
                st.draining = None;
                st.dump = None;
                return Frame::ok();
            }
            Frame::error(format!("ERR commit for epoch {epoch} without matching prepare"))
        }
        "node.dump" if args.len() == 3 => dump(node, args),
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

const CHUNK_ELEMS: usize = 1000;
const CHUNK_BYTES: usize = 1 << 20;

/// Names of the keys that move away, built once per change. Only the cheap copy of the names
/// happens under the lock; the ring lookups don't, so other keys aren't held up. That is safe
/// because moving keys are frozen: none can appear or vanish before COMMIT.
fn moving_names(node: &Node) -> Result<Arc<Vec<Bytes>>, Frame> {
    let (all, me, ring, pending) = {
        let st = node.lock();
        if st.pending.is_none() {
            return Err(Frame::error("ERR dump without pending change"));
        }
        if let Some(names) = &st.dump {
            return Ok(names.clone());
        }
        let all: Vec<Bytes> = node.db.with_data(|m| m.keys().cloned().collect());
        (all, st.me.clone(), st.ring.clone(), st.pending.clone())
    };
    let names: Vec<Bytes> =
        all.into_iter().filter(|k| owns(&ring, &me, k) && !owns(&pending, &me, k)).collect();
    let names = Arc::new(names);
    let mut st = node.lock();
    if st.pending != pending {
        return Err(Frame::error("ERR change ended during dump"));
    }
    st.dump = Some(names.clone());
    Ok(names)
}

/// `NODE.DUMP <key_index> <elem_offset>`: one chunk of the keys that move away.
fn dump(node: &Node, args: &[Bytes]) -> Frame {
    let parse = |b: &Bytes| String::from_utf8_lossy(b).parse::<usize>().ok();
    let (Some(key_index), Some(elem_offset)) = (parse(&args[1]), parse(&args[2])) else {
        return Frame::error("ERR bad dump cursor");
    };
    let names = match moving_names(node) {
        Ok(names) => names,
        Err(e) => return e,
    };
    let total = names.len();
    let (mut ki, mut eo) = (key_index, elem_offset);
    let mut entries: Vec<Frame> = Vec::new();
    let (mut elems, mut bytes) = (0usize, 0usize);
    let result: Result<(), String> = node.db.with_data(|m| {
        while ki < total {
            if elems > 0 && (elems >= CHUNK_ELEMS || bytes >= CHUNK_BYTES) {
                break;
            }
            let k = &names[ki];
            match m.get(k) {
                None => return Err(format!("ERR dump key {} is missing", String::from_utf8_lossy(k))),
                Some(Value::Str(s)) => {
                    entries.push(Frame::Array(vec![Frame::Bulk(k.clone()), Frame::bulk("s"), Frame::Bulk(s.clone())]));
                    elems += 1;
                    bytes += k.len() + s.len();
                    ki += 1;
                    eo = 0;
                }
                Some(Value::List(l)) => {
                    if eo >= l.len() {
                        ki += 1;
                        eo = 0;
                        continue;
                    }
                    let start = eo;
                    let mut items: Vec<Frame> = Vec::new();
                    for item in l.range(start..) {
                        if elems > 0 && (elems >= CHUNK_ELEMS || bytes >= CHUNK_BYTES) {
                            break;
                        }
                        items.push(Frame::Bulk(item.clone()));
                        elems += 1;
                        bytes += item.len();
                    }
                    let end = start + items.len();
                    let mut e = vec![
                        Frame::Bulk(k.clone()),
                        Frame::bulk("l"),
                        Frame::bulk(start.to_string()),
                        Frame::bulk(items.len().to_string()),
                    ];
                    e.extend(items);
                    entries.push(Frame::Array(e));
                    if end >= l.len() {
                        ki += 1;
                        eo = 0;
                    } else {
                        eo = end;
                    }
                }
            }
        }
        Ok(())
    });
    if let Err(e) = result {
        return Frame::error(e);
    }
    let (next_ki, next_eo) = if ki >= total { (total, 0) } else { (ki, eo) };
    let mut out =
        vec![Frame::bulk(total.to_string()), Frame::bulk(next_ki.to_string()), Frame::bulk(next_eo.to_string())];
    out.extend(entries);
    Frame::Array(out)
}

/// `NODE.IMPORT <epoch> <entries…>`; see docs/MIGRATION.md §4.
fn import(node: &Node, args: &[Bytes]) -> Frame {
    enum Entry {
        Str(Bytes, Bytes),
        Part(Bytes, usize, Vec<Bytes>),
    }
    let bad = || Frame::error("ERR bad import framing");
    let Some(epoch) = String::from_utf8_lossy(&args[1]).parse::<u64>().ok() else {
        return Frame::error("ERR bad epoch");
    };
    let num = |i: usize| args.get(i).and_then(|n| String::from_utf8_lossy(n).parse::<usize>().ok());
    let mut entries: Vec<Entry> = Vec::new();
    let mut i = 2;
    while i < args.len() {
        let Some(tag) = args.get(i + 1) else { return bad() };
        match tag.as_ref() {
            b"s" => {
                let Some(v) = args.get(i + 2) else { return bad() };
                entries.push(Entry::Str(args[i].clone(), v.clone()));
                i += 3;
            }
            b"l" => {
                let (Some(offset), Some(n)) = (num(i + 2), num(i + 3)) else {
                    return bad();
                };
                let start = i + 4;
                let Some(end) = start.checked_add(n).filter(|e| *e <= args.len()) else {
                    return bad();
                };
                if offset.checked_add(n).is_none() {
                    return bad();
                }
                entries.push(Entry::Part(args[i].clone(), offset, args[start..end].to_vec()));
                i = end;
            }
            _ => return bad(),
        }
    }
    let st = node.lock();
    if st.pending.as_ref().map(|p| p.epoch) != Some(epoch) {
        return Frame::error(format!("ERR import for epoch {epoch} without matching prepare"));
    }
    let key_of = |e: &Entry| match e {
        Entry::Str(k, _) | Entry::Part(k, _, _) => k.clone(),
    };
    if !entries.iter().all(|e| owns(&st.pending, &st.me, &key_of(e))) {
        return Frame::error("ERR import of key not owned under pending ring");
    }
    let count = entries.len() as i64;
    let result: Result<(), Frame> = node.db.with_data(|m| {
        // Check every gap first, simulating list lengths in order.
        let mut sim: HashMap<Bytes, usize> = HashMap::new();
        for e in &entries {
            match e {
                Entry::Str(k, _) => {
                    sim.insert(k.clone(), 0);
                }
                Entry::Part(k, offset, items) => {
                    let cur = *sim.entry(k.clone()).or_insert_with(|| match m.get(k) {
                        Some(Value::List(l)) => l.len(),
                        _ => 0,
                    });
                    let end = offset + items.len();
                    if cur >= end {
                        continue;
                    }
                    if cur != *offset {
                        return Err(Frame::error("ERR import gap"));
                    }
                    sim.insert(k.clone(), end);
                }
            }
        }
        for e in entries {
            match e {
                Entry::Str(k, v) => {
                    m.insert(k, Value::Str(v));
                }
                Entry::Part(k, offset, items) => {
                    let cur = match m.get(&k) {
                        Some(Value::List(l)) => l.len(),
                        _ => 0,
                    };
                    if cur >= offset + items.len() {
                        continue;
                    }
                    match m.get_mut(&k) {
                        Some(Value::List(l)) => l.extend(items),
                        _ => {
                            m.insert(k, Value::List(items.into_iter().collect()));
                        }
                    }
                }
            }
        }
        Ok(())
    });
    match result {
        Ok(()) => Frame::Integer(count),
        Err(e) => e,
    }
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
