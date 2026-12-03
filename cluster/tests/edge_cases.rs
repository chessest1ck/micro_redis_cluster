//! Edge cases: repeated and out-of-date messages, failed changes, waiting clients, very large moves.
mod common;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use cluster::ring::Ring;
use cluster::{coordinator, node, router};
use common::*;
use micro_redis::connection::Connection;
use micro_redis::db::Value;
use micro_redis::{Client, Db, Frame};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

fn is_err(f: &Frame) -> bool {
    matches!(f, Frame::Error(e) if e.starts_with("ERR"))
}

/// A TCP proxy in front of `target`. `hook` sees each request's command name and
/// may return a reply to send instead of forwarding it.
async fn proxy<F, Fut>(target: String, hook: F) -> String
where
    F: Fn(String) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Option<Frame>> + Send,
{
    let (l, addr) = bind().await;
    tokio::spawn(async move {
        while let Ok((s, _)) = l.accept().await {
            let (target, hook) = (target.clone(), hook.clone());
            tokio::spawn(async move {
                let mut conn = Connection::new(s);
                let mut up = Client::connect(target.as_str()).await.unwrap();
                while let Ok(Some(Frame::Array(items))) = conn.read_request().await {
                    let args: Vec<Bytes> = items
                        .into_iter()
                        .map(|f| if let Frame::Bulk(b) = f { b } else { panic!() })
                        .collect();
                    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
                    let reply = match hook(name).await {
                        Some(r) => r,
                        None => up.command(args).await.unwrap(),
                    };
                    conn.write_frame(&reply).await.unwrap();
                    conn.flush().await.unwrap();
                }
            });
        }
    });
    addr
}

async fn start_coord(ring: &Ring) -> String {
    let (l, addr) = bind().await;
    tokio::spawn(coordinator::run(l, ring.clone()));
    addr
}

async fn status(coord: &str) -> String {
    match one(coord, &["CLUSTER.STATUS"]).await {
        Frame::Bulk(b) => String::from_utf8(b.to_vec()).unwrap(),
        other => panic!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn c1_repeated_prepare_still_waits_for_the_drain() {
    let n = start_node().await;
    let r1 = Ring::new(1, 10, vec![n.clone()]);
    setring(&n, &r1).await;
    one(&n, &["SET", "k", "v"]).await;
    // Fill the socket with replies nobody reads, so a write's reply can't be flushed.
    let s = TcpStream::connect(&n).await.unwrap();
    let (rd, mut wr) = s.into_split();
    let writer = tokio::spawn(async move {
        let req = b"*3\r\n$5\r\nRPUSH\r\n$1\r\nk\r\n$1\r\nx\r\n".repeat(500);
        loop {
            if wr.write_all(&req).await.is_err() {
                return;
            }
        }
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    let r2 = r1.with_node("127.0.0.1:1");
    let first = timeout(Duration::from_millis(500), prepare(&n, &r2)).await;
    assert!(first.is_err(), "test setup: the first PREPARE should be blocked on the drain");
    let second = timeout(Duration::from_millis(500), prepare(&n, &r2)).await;
    assert!(second.is_err(), "retried PREPARE replied {second:?} while a reply was still unflushed");
    writer.abort();
    let _ = writer.await;
    drop(rd);
    assert_eq!(timeout(Duration::from_secs(5), prepare(&n, &r2)).await.unwrap(), Frame::ok());
}

#[tokio::test]
async fn c2_stale_messages_are_rejected_and_change_nothing() {
    let n = start_node().await;
    let r10 = Ring::new(10, 10, vec![n.clone()]);
    setring(&n, &r10).await;
    let args = |cmd: &str, r: &Ring| {
        let mut a = vec![cmd.to_string(), "other:1".to_string()];
        a.extend(r.to_args());
        a
    };
    let r2 = Ring::new(2, 10, vec!["other:1".into()]);
    for cmd in ["NODE.PREPARE", "NODE.SETRING"] {
        let a = args(cmd, &r2);
        let a: Vec<&str> = a.iter().map(String::as_str).collect();
        let reply = one(&n, &a).await;
        assert!(is_err(&reply), "{cmd} for an old epoch replied {reply:?}");
        assert_eq!(state(&n).await[0], n, "{cmd} changed the node's address");
    }
    assert!(is_err(&commit(&n, 2).await));
    // Same epoch, different ring: not a duplicate.
    let other = Ring::new(10, 10, vec!["other:1".into()]);
    let a = args("NODE.PREPARE", &other);
    let a: Vec<&str> = a.iter().map(String::as_str).collect();
    assert!(is_err(&one(&n, &a).await));
    // True duplicates are still fine.
    assert_eq!(setring(&n, &r10).await, Frame::ok());
    assert_eq!(prepare(&n, &r10).await, Frame::ok());
    assert_eq!(commit(&n, 10).await, Frame::ok());
}

#[tokio::test]
async fn c2_add_node_rejects_an_empty_node_from_a_newer_epoch() {
    let (a, x) = (start_node().await, start_node().await);
    setring(&x, &Ring::new(10, 100, vec!["elsewhere:1".into()])).await;
    let coord = start_coord(&Ring::new(1, 100, vec![a.clone()])).await;
    let reply = timeout(Duration::from_secs(10), one(&coord, &["CLUSTER.ADDNODE", &x])).await.unwrap();
    assert!(is_err(&reply), "add-node accepted it: {reply:?}");
    let s = status(&coord).await;
    assert!(s.contains("epoch: 1") && s.contains("change: none"), "{s}");
    assert_eq!(state(&a).await[2], "0", "the existing node was left frozen");
}

#[tokio::test]
async fn c4_leaving_node_stays_listed_until_it_commits() {
    let (a, real) = (start_node().await, start_node().await);
    let gate = Arc::new(tokio::sync::Notify::new());
    let g = gate.clone();
    let x = proxy(real, move |name| {
        let g = g.clone();
        async move {
            if name == "NODE.COMMIT" {
                g.notified().await;
            }
            None
        }
    })
    .await;
    let coord = start_coord(&Ring::new(1, 100, vec![a, x.clone()])).await;
    let (c, x2) = (coord.clone(), x.clone());
    let change = tokio::spawn(async move { one(&c, &["CLUSTER.REMOVENODE", &x2]).await });
    let mut s = String::new();
    for _ in 0..100 {
        s = status(&coord).await;
        if s.contains("epoch: 2") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(s.contains("epoch: 2") && s.contains(&x) && s.contains("(leaving)") && s.lines().any(|l| l.contains(&x) && l.contains("leaving")), "{s}");
    gate.notify_one();
    assert_eq!(change.await.unwrap(), Frame::ok());
}

#[tokio::test]
async fn c4_no_new_change_after_a_failed_one() {
    let (a, real) = (start_node().await, start_node().await);
    let bad = proxy(real, |name| async move {
        (name == "NODE.PREPARE").then(|| Frame::error("ERR injected"))
    })
    .await;
    let coord = start_coord(&Ring::new(1, 100, vec![a])).await;
    assert!(is_err(&one(&coord, &["CLUSTER.ADDNODE", &bad]).await));
    let before = status(&coord).await;
    assert!(before.contains("failed"), "{before}");
    let fresh = start_node().await;
    let reply = one(&coord, &["CLUSTER.ADDNODE", &fresh]).await;
    assert!(matches!(&reply, Frame::Error(e) if e.contains("earlier change failed")), "{reply:?}");
    let after = status(&coord).await;
    assert!(after.contains("injected"), "the original failure was overwritten: {after}");
}

/// 50 clients stuck on a frozen key for a second: how often does the router ask the coordinator?
#[tokio::test(flavor = "multi_thread")]
async fn c5_stalled_clients_share_ring_fetches() {
    let (a, b) = (start_node().await, start_node().await);
    let r1 = Ring::new(1, 100, vec![a.clone()]);
    setring(&a, &r1).await;
    let shared = Arc::new(Mutex::new(r1.clone()));
    let (l, real) = bind().await;
    tokio::spawn(coordinator::run_shared(l, shared.clone(), Arc::new(tokio::sync::Mutex::new(()))));
    let fetches = Arc::new(AtomicUsize::new(0));
    let f = fetches.clone();
    let coord = proxy(real, move |_| {
        f.fetch_add(1, Ordering::SeqCst);
        async { None }
    })
    .await;
    let (l, r) = bind().await;
    tokio::spawn(router::run(l, coord, Duration::from_secs(3600)));
    one(&r, &["PING"]).await;
    let r2 = r1.with_node(&b);
    let key = (0..).map(|i| format!("k{i}")).find(|k| r2.owner(k.as_bytes()) == Some(&b)).unwrap();
    prepare(&a, &r2).await;
    prepare(&b, &r2).await;
    fetches.store(0, Ordering::SeqCst);
    let clients: Vec<_> = (0..50)
        .map(|_| {
            let (r, key) = (r.clone(), key.clone());
            tokio::spawn(async move { one(&r, &["SET", &key, "v"]).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let during = fetches.load(Ordering::SeqCst);
    commit(&b, 2).await;
    *shared.lock().unwrap() = r2.clone();
    commit(&a, 2).await;
    for c in clients {
        assert_eq!(timeout(Duration::from_secs(5), c).await.unwrap().unwrap(), Frame::ok());
    }
    println!("ring fetches while 50 clients stalled for 1 s: {during}");
    assert!(during < 100, "{during} fetches for 50 clients stalled 1 s");
}

/// More moving keys than RESP allows in one array (1 048 576) must still migrate.
#[tokio::test(flavor = "multi_thread")]
async fn c6_moves_more_keys_than_fit_in_one_reply() {
    let db = Db::new();
    let (l, a) = bind().await;
    tokio::spawn(node::run(l, db.clone()));
    let b = start_node().await;
    let r1 = Ring::new(1, 100, vec![a.clone()]);
    let r2 = r1.with_node(&b);
    let n = 2_600_000usize;
    db.with_data(|m| {
        for i in 0..n {
            m.insert(Bytes::from(format!("k{i}")), Value::Str(Bytes::from_static(b"v")));
        }
    });
    let moving = (0..n).filter(|i| r2.owner(format!("k{i}").as_bytes()) == Some(&b)).count();
    println!("moving {moving}");
    assert!(moving > 1_048_576, "test setup");
    let coord = start_coord(&r1).await;
    let t = std::time::Instant::now();
    let reply = timeout(Duration::from_secs(90), one(&coord, &["CLUSTER.ADDNODE", &b])).await;
    println!("{reply:?} after {:?}", t.elapsed());
    assert_eq!(reply.expect("add-node never finished: moving keys are frozen forever"), Frame::ok());
    assert_eq!(dbsize(&b).await as usize, moving);
    assert_eq!(dbsize(&a).await as usize, n - moving);
}

/// Many big lists: 256 of them in one IMPORT would exceed the same limit.
#[tokio::test(flavor = "multi_thread")]
async fn c6_moves_many_big_lists() {
    let db = Db::new();
    let (l, a) = bind().await;
    tokio::spawn(node::run(l, db.clone()));
    let b = start_node().await;
    let r1 = Ring::new(1, 100, vec![a.clone()]);
    let list: VecDeque<Bytes> = (0..10_000).map(|i| Bytes::from(i.to_string())).collect();
    db.with_data(|m| {
        for i in 0..400 {
            m.insert(Bytes::from(format!("l{i}")), Value::List(list.clone()));
        }
    });
    let coord = start_coord(&r1).await;
    let reply = timeout(Duration::from_secs(60), one(&coord, &["CLUSTER.ADDNODE", &b])).await;
    assert_eq!(reply.expect("never finished"), Frame::ok());
    let r2 = r1.with_node(&b);
    let k = (0..400).map(|i| format!("l{i}")).find(|k| r2.owner(k.as_bytes()) == Some(&b)).unwrap();
    assert_eq!(one(&b, &["LLEN", &k]).await, Frame::Integer(10_000));
    assert_eq!(one(&b, &["LRANGE", &k, "-1", "-1"]).await, Frame::Array(vec![Frame::bulk("9999")]));
    assert_eq!(dbsize(&a).await + dbsize(&b).await, 400);
}

/// Claim 3, the scenario outside the failure model: the connection dies after the node
/// applied a push but before the router got the reply. Documents the known limit.
#[tokio::test]
#[ignore = "known limit: outside the assignment's failure model (see MIGRATION.md section 0)"]
async fn c3_reset_after_apply_would_duplicate_a_push() {
    let real = start_node().await;
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let x = l.local_addr().unwrap().to_string();
    let ring = Ring::new(1, 10, vec![x.clone()]);
    let mut a = vec!["NODE.SETRING".to_string(), x.clone()];
    a.extend(ring.to_args());
    one(&real, &a.iter().map(String::as_str).collect::<Vec<_>>()).await;
    let target = real.clone();
    tokio::spawn(async move {
        let mut first = true;
        while let Ok((s, _)) = l.accept().await {
            let mut conn = Connection::new(s);
            let mut up = Client::connect(target.as_str()).await.unwrap();
            let Ok(Some(Frame::Array(items))) = conn.read_request().await else { continue };
            let args: Vec<Bytes> = items.into_iter().map(|f| if let Frame::Bulk(b) = f { b } else { panic!() }).collect();
            let reply = up.command(args).await.unwrap();
            if std::mem::take(&mut first) {
                continue; // applied, reply lost
            }
            conn.write_frame(&reply).await.unwrap();
            conn.flush().await.unwrap();
        }
    });
    let (cl, coord) = bind().await;
    tokio::spawn(coordinator::run_shared(cl, Arc::new(Mutex::new(ring)), Arc::new(tokio::sync::Mutex::new(()))));
    let (rl, r) = bind().await;
    tokio::spawn(router::run(rl, coord, Duration::from_secs(3600)));
    one(&r, &["RPUSH", "l", "x"]).await;
    assert_eq!(one(&real, &["LLEN", "l"]).await, Frame::Integer(1));
}
