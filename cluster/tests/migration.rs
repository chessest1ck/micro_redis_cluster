mod common;

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use cluster::ring::Ring;
use cluster::{coordinator, router};
use common::*;
use micro_redis::Frame;

async fn limit<F: Future>(secs: u64, f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(secs), f).await.expect("test timed out")
}

struct Cluster {
    coord: String,
    nodes: Vec<String>,
    routers: Vec<String>,
    r1: Ring,
}

/// Real coordinator (start-up SETRING included), `n` nodes, two routers.
async fn cluster(n: usize) -> Cluster {
    let mut nodes = Vec::new();
    for _ in 0..n {
        nodes.push(start_node().await);
    }
    let r1 = Ring::new(1, 100, nodes.clone());
    let (l, coord) = bind().await;
    tokio::spawn(coordinator::run(l, r1.clone()));
    let mut routers = Vec::new();
    for _ in 0..2 {
        let (l, addr) = bind().await;
        tokio::spawn(router::run(l, coord.clone(), Duration::from_millis(100)));
        assert_eq!(one(&addr, &["PING"]).await, Frame::Simple("PONG".into()));
        routers.push(addr);
    }
    Cluster { coord, nodes, routers, r1 }
}

fn bulks(items: &[String]) -> Frame {
    Frame::Array(items.iter().map(|s| Frame::bulk(s.clone())).collect())
}

fn err_text(f: &Frame) -> String {
    match f {
        Frame::Error(e) => e.clone(),
        other => panic!("expected an error, got {other:?}"),
    }
}

async fn status_text(coord: &str) -> String {
    match one(coord, &["CLUSTER.STATUS"]).await {
        Frame::Bulk(b) => String::from_utf8(b.to_vec()).unwrap(),
        other => panic!("status failed: {other:?}"),
    }
}

async fn write_data(router: &str) -> (Vec<(String, String)>, Vec<(String, Vec<String>)>) {
    let mut c = connect_retry(router).await;
    let mut strings = Vec::new();
    for i in 0..500 {
        let (k, v) = (format!("s:{i}"), format!("val-{i}"));
        assert_eq!(cmd(&mut c, &["SET", &k, &v]).await, Frame::ok());
        strings.push((k, v));
    }
    let mut lists = Vec::new();
    for i in 0..100 {
        let k = format!("l:{i}");
        let vals: Vec<String> = (0..3).map(|j| format!("{i}-{j}")).collect();
        for v in &vals {
            assert!(matches!(cmd(&mut c, &["RPUSH", &k, v]).await, Frame::Integer(_)));
        }
        lists.push((k, vals));
    }
    (strings, lists)
}

/// Every value reads back through `router`; placement matches `ring` exactly.
async fn verify_data(
    router: &str,
    ring: &Ring,
    others: &[String],
    strings: &[(String, String)],
    lists: &[(String, Vec<String>)],
) {
    let moved = Frame::error(format!("MOVED {}", ring.epoch));
    let mut c = connect_retry(router).await;
    let mut pool = Pool::default();
    for (k, v) in strings {
        assert_eq!(cmd(&mut c, &["GET", k]).await, Frame::bulk(v.clone()), "via router: {k}");
        let owner = ring.owner(k.as_bytes()).unwrap();
        assert_eq!(pool.cmd(owner, &["GET", k]).await, Frame::bulk(v.clone()), "owner: {k}");
        for n in ring.nodes.iter().chain(others) {
            if n != owner {
                assert_eq!(pool.cmd(n, &["GET", k]).await, moved, "{n} for {k}");
            }
        }
    }
    for (k, vals) in lists {
        assert_eq!(cmd(&mut c, &["LRANGE", k, "0", "-1"]).await, bulks(vals), "via router: {k}");
        let owner = ring.owner(k.as_bytes()).unwrap();
        assert_eq!(pool.cmd(owner, &["LRANGE", k, "0", "-1"]).await, bulks(vals), "owner: {k}");
        for n in ring.nodes.iter().chain(others) {
            if n != owner {
                assert_eq!(pool.cmd(n, &["LRANGE", k, "0", "-1"]).await, moved, "{n} for {k}");
            }
        }
    }
}

async fn total_keys(nodes: &[String]) -> i64 {
    let mut t = 0;
    for n in nodes {
        t += dbsize(n).await;
    }
    t
}

// ---------------------------------------------------------------- 1

fn entry_key(f: &Frame) -> Bytes {
    match f {
        Frame::Array(items) => match &items[0] {
            Frame::Bulk(b) => b.clone(),
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

fn sorted_entries(f: Frame) -> Vec<Frame> {
    let Frame::Array(mut items) = f else { panic!("DUMP did not return an array: {f:?}") };
    // [total, next_key, next_offset, entries...]; these small test sets always fit in one chunk.
    let header: Vec<Frame> = items.drain(..3).collect();
    assert_eq!(header[1], header[0], "dump not finished in one chunk");
    items.sort_by_key(entry_key);
    items
}

/// Dump entry -> flat IMPORT arguments.
fn flatten(entry: &Frame) -> Vec<String> {
    let Frame::Array(items) = entry else { panic!() };
    let parts: Vec<String> = items
        .iter()
        .map(|i| match i {
            Frame::Bulk(b) => String::from_utf8(b.to_vec()).unwrap(),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    // Entries are already in IMPORT framing.
    parts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dump_and_import() {
    limit(30, async {
        let a = start_node().await;
        let b = start_node().await;
        let c = start_node().await;
        let r1 = Ring::new(1, 100, vec![a.clone(), b.clone()]);
        let r2 = r1.with_node(&c);
        for n in [&a, &b] {
            assert_eq!(setring(n, &r1).await, Frame::ok());
        }
        let mut pool = Pool::default();
        let mut expected: HashMap<String, Vec<Frame>> = HashMap::new(); // source -> moving entries
        let mut moving_keys = Vec::new();
        for i in 0..300 {
            let k = format!("s{i}");
            let owner = r1.owner(k.as_bytes()).unwrap().to_string();
            assert_eq!(pool.cmd(&owner, &["SET", &k, &format!("v{i}")]).await, Frame::ok());
            if r2.owner(k.as_bytes()) != Some(owner.as_str()) {
                expected.entry(owner).or_default().push(Frame::Array(vec![
                    Frame::bulk(k.clone()),
                    Frame::bulk("s"),
                    Frame::bulk(format!("v{i}")),
                ]));
                moving_keys.push(k);
            }
        }
        for i in 0..60 {
            let k = format!("l{i}");
            let owner = r1.owner(k.as_bytes()).unwrap().to_string();
            for v in ["x", "y", "z"] {
                assert!(matches!(
                    pool.cmd(&owner, &["RPUSH", &k, &format!("{v}{i}")]).await,
                    Frame::Integer(_)
                ));
            }
            if r2.owner(k.as_bytes()) != Some(owner.as_str()) {
                expected.entry(owner).or_default().push(Frame::Array(vec![
                    Frame::bulk(k.clone()),
                    Frame::bulk("l"),
                    Frame::bulk("0"),
                    Frame::bulk("3"),
                    Frame::bulk(format!("x{i}")),
                    Frame::bulk(format!("y{i}")),
                    Frame::bulk(format!("z{i}")),
                ]));
                moving_keys.push(k);
            }
        }
        assert!(moving_keys.len() > 10, "too few moving keys for a useful test");

        // DUMP without a pending change is an error.
        assert!(err_text(&one(&a, &["NODE.DUMP", "0", "0"]).await).contains("dump without pending change"));
        assert!(err_text(&one(&a, &["NODE.DUMP"]).await).contains("wrong number of arguments"));

        for n in [&a, &b, &c] {
            assert_eq!(prepare(n, &r2).await, Frame::ok());
        }
        let mut all_entries = Vec::new();
        for src in [&a, &b] {
            let got = sorted_entries(one(src, &["NODE.DUMP", "0", "0"]).await);
            let mut want = expected.remove(src).unwrap_or_default();
            want.sort_by_key(entry_key);
            assert_eq!(got, want, "dump of {src}");
            all_entries.extend(got);
        }
        // c owns nothing yet, so it has nothing to dump... but it has no keys either.
        assert_eq!(sorted_entries(one(&c, &["NODE.DUMP", "0", "0"]).await).len(), 0);

        let flat: Vec<String> = all_entries.iter().flat_map(flatten).collect();
        let import = |epoch: &str, body: &[String]| -> Vec<String> {
            let mut v = vec!["NODE.IMPORT".to_string(), epoch.to_string()];
            v.extend(body.iter().cloned());
            v
        };
        let run = |args: Vec<String>| {
            let c = c.clone();
            async move {
                let refs: Vec<&str> = args.iter().map(String::as_str).collect();
                one(&c, &refs).await
            }
        };

        // Wrong epoch.
        let reply = run(import("9", &flat)).await;
        assert!(err_text(&reply).contains("without matching prepare"), "{reply:?}");
        assert_eq!(dbsize(&c).await, 0);

        // A key that stays on a or b (not owned by c under R2): the whole batch is refused.
        let stay = (0..10_000)
            .map(|i| format!("stay{i}"))
            .find(|k| r2.owner(k.as_bytes()) != Some(c.as_str()))
            .unwrap();
        let mut mixed = flat.clone();
        mixed.extend([stay, "s".to_string(), "v".to_string()]);
        let reply = run(import("2", &mixed)).await;
        assert!(err_text(&reply).contains("not owned under pending"), "{reply:?}");
        assert_eq!(dbsize(&c).await, 0);

        // Framing errors apply nothing.
        for bad in [
            vec!["k".to_string(), "s".to_string()],
            vec!["k".to_string(), "q".to_string(), "v".to_string()],
            vec!["k".to_string(), "l".to_string(), "0".to_string(), "3".to_string(), "a".to_string()],
            vec!["k".to_string(), "l".to_string(), "0".to_string(), "x".to_string()],
            vec!["k".to_string(), "l".to_string(), "0".to_string()],
        ] {
            let mut body = flat.clone();
            body.extend(bad);
            let reply = run(import("2", &body)).await;
            assert!(err_text(&reply).contains("bad import framing"), "{reply:?}");
            assert_eq!(dbsize(&c).await, 0);
        }

        // Correct import.
        let reply = run(import("2", &flat)).await;
        assert_eq!(reply, Frame::Integer(all_entries.len() as i64));
        assert_eq!(dbsize(&c).await, all_entries.len() as i64);
        // Importing again overwrites (idempotent).
        assert_eq!(run(import("2", &flat)).await, Frame::Integer(all_entries.len() as i64));
        assert_eq!(dbsize(&c).await, all_entries.len() as i64);

        // Still importing: refused until COMMIT.
        assert_eq!(one(&c, &["GET", &moving_keys[0]]).await, Frame::error("TRYAGAIN"));
        assert_eq!(commit(&c, 2).await, Frame::ok());
        for n in [&a, &b] {
            assert_eq!(commit(n, 2).await, Frame::ok());
        }
        for k in &moving_keys {
            let reply = if k.starts_with('s') {
                one(&c, &["GET", k]).await
            } else {
                one(&c, &["LRANGE", k, "0", "-1"]).await
            };
            let want = if let Some(i) = k.strip_prefix('s') {
                Frame::bulk(format!("v{i}"))
            } else {
                let i = k.strip_prefix('l').unwrap();
                bulks(&[format!("x{i}"), format!("y{i}"), format!("z{i}")])
            };
            assert_eq!(reply, want, "{k}");
        }
    })
    .await
}

// ---------------------------------------------------------------- 2, 3

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn add_then_remove_with_data() {
    limit(60, async {
        let cl = cluster(3).await;
        let (strings, lists) = write_data(&cl.routers[0]).await;

        let d = start_node().await;
        assert_eq!(one(&cl.coord, &["CLUSTER.ADDNODE", &d]).await, Frame::ok());
        let r2 = cl.r1.with_node(&d);
        verify_data(&cl.routers[1], &r2, &[], &strings, &lists).await;
        let mut members = cl.nodes.clone();
        members.push(d.clone());
        assert_eq!(total_keys(&members).await, 600);
        let st = status_text(&cl.coord).await;
        assert!(st.contains("epoch: 2\n"), "{st}");
        assert!(st.contains("change: none\n"), "{st}");
        assert!(st.contains("nodes: 4\n"), "{st}");

        let gone = cl.nodes[1].clone();
        assert_eq!(one(&cl.coord, &["CLUSTER.REMOVENODE", &gone]).await, Frame::ok());
        let r3 = r2.without_node(&gone);
        verify_data(&cl.routers[1], &r3, std::slice::from_ref(&gone), &strings, &lists).await;
        assert_eq!(dbsize(&gone).await, 0);
        assert_eq!(total_keys(&r3.nodes).await, 600);
        assert_eq!(one(&gone, &["GET", "s:1"]).await, Frame::error("MOVED 3"));
        let st = status_text(&cl.coord).await;
        assert!(st.contains("epoch: 3\n"), "{st}");
        assert!(st.contains("change: none\n"), "{st}");
        assert!(st.contains("nodes: 3\n"), "{st}");
    })
    .await
}

// ---------------------------------------------------------------- 4

struct Record {
    strings: Vec<(String, String)>,
    lists: Vec<(String, Vec<String>)>,
}

async fn load_task(t: usize, router: String, stop: Arc<AtomicBool>) -> Record {
    let mut c = connect_retry(&router).await;
    let mut strings: Vec<(String, String)> = (0..20).map(|i| (format!("key:{t}:{i}"), String::new())).collect();
    let mut lists: Vec<(String, Vec<String>)> = (0..5).map(|j| (format!("list:{t}:{j}"), Vec::new())).collect();
    let mut counter = 0u64;
    let mut seq = 0u64;
    while !stop.load(Ordering::SeqCst) {
        counter += 1;
        for (k, last) in strings.iter_mut() {
            let v = counter.to_string();
            assert_eq!(cmd(&mut c, &["SET", k, &v]).await, Frame::ok(), "SET {k}");
            *last = v;
        }
        seq += 1;
        for (j, (k, acked)) in lists.iter_mut().enumerate() {
            let v = format!("{t}-{j}-{seq}");
            let reply = cmd(&mut c, &["RPUSH", k, &v]).await;
            assert!(matches!(reply, Frame::Integer(_)), "RPUSH {k}: {reply:?}");
            acked.push(v);
        }
    }
    Record { strings, lists }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_lost_writes_under_load() {
    limit(60, async {
        let cl = cluster(3).await;
        let stop = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::new();
        for t in 0..8 {
            let router = cl.routers[t % 2].clone();
            tasks.push(tokio::spawn(load_task(t, router, stop.clone())));
        }
        tokio::time::sleep(Duration::from_millis(1000)).await;
        let d = start_node().await;
        assert_eq!(one(&cl.coord, &["CLUSTER.ADDNODE", &d]).await, Frame::ok());
        tokio::time::sleep(Duration::from_millis(300)).await;
        let gone = cl.nodes[0].clone();
        assert_eq!(one(&cl.coord, &["CLUSTER.REMOVENODE", &gone]).await, Frame::ok());
        tokio::time::sleep(Duration::from_millis(300)).await;
        stop.store(true, Ordering::SeqCst);

        let mut records = Vec::new();
        for t in tasks {
            records.push(t.await.expect("load task failed"));
        }
        let r3 = cl.r1.with_node(&d).without_node(&gone);
        let mut c = connect_retry(&cl.routers[0]).await;
        let mut pool = Pool::default();
        let mut keys = 0;
        let mut everyone = r3.nodes.clone();
        everyone.push(gone.clone());
        for rec in &records {
            for (k, last) in &rec.strings {
                keys += 1;
                assert!(!last.is_empty());
                assert_eq!(cmd(&mut c, &["GET", k]).await, Frame::bulk(last.clone()), "{k}");
                let owner = r3.owner(k.as_bytes()).unwrap();
                for n in &everyone {
                    let want = if n == owner { Frame::bulk(last.clone()) } else { Frame::error("MOVED 3") };
                    assert_eq!(pool.cmd(n, &["GET", k]).await, want, "{n} for {k}");
                }
            }
            for (k, acked) in &rec.lists {
                keys += 1;
                assert!(!acked.is_empty());
                assert_eq!(cmd(&mut c, &["LRANGE", k, "0", "-1"]).await, bulks(acked), "{k}");
                let owner = r3.owner(k.as_bytes()).unwrap();
                for n in &everyone {
                    let want = if n == owner { Frame::Integer(acked.len() as i64) } else { Frame::error("MOVED 3") };
                    assert_eq!(pool.cmd(n, &["LLEN", k]).await, want, "{n} for {k}");
                }
            }
        }
        assert_eq!(total_keys(&everyone).await, keys);
    })
    .await
}

// ---------------------------------------------------------------- 5

async fn assert_unchanged(coord: &str, epoch: u64) {
    let st = status_text(coord).await;
    assert!(st.contains(&format!("epoch: {epoch}\n")), "{st}");
    assert!(st.contains("change: none\n"), "{st}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn validation_errors() {
    limit(30, async {
        let cl = cluster(3).await;

        let reply = one(&cl.coord, &["CLUSTER.ADDNODE", &cl.nodes[0]]).await;
        assert!(err_text(&reply).contains("already a member"), "{reply:?}");
        assert_unchanged(&cl.coord, 1).await;

        let full = start_node().await;
        assert_eq!(setring(&full, &Ring::new(1, 100, vec![full.clone()])).await, Frame::ok());
        assert_eq!(one(&full, &["SET", "k", "v"]).await, Frame::ok());
        let reply = one(&cl.coord, &["CLUSTER.ADDNODE", &full]).await;
        assert!(err_text(&reply).contains("is not empty"), "{reply:?}");
        assert_unchanged(&cl.coord, 1).await;

        let reply = one(&cl.coord, &["CLUSTER.REMOVENODE", "127.0.0.1:1"]).await;
        assert!(err_text(&reply).contains("is not a member"), "{reply:?}");
        assert_unchanged(&cl.coord, 1).await;

        let single = cluster(1).await;
        let reply = one(&single.coord, &["CLUSTER.REMOVENODE", &single.nodes[0]]).await;
        assert!(err_text(&reply).contains("cannot remove the last node"), "{reply:?}");
        assert_unchanged(&single.coord, 1).await;
    })
    .await
}

// ---------------------------------------------------------------- 6

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_queue() {
    limit(60, async {
        let cl = cluster(3).await;
        let (strings, lists) = write_data(&cl.routers[0]).await;
        let d = start_node().await;
        let e = start_node().await;
        let (c1, c2) = (cl.coord.clone(), cl.coord.clone());
        let (d2, e2) = (d.clone(), e.clone());
        let h1 = tokio::spawn(async move { one(&c1, &["CLUSTER.ADDNODE", &d2]).await });
        let h2 = tokio::spawn(async move { one(&c2, &["CLUSTER.ADDNODE", &e2]).await });
        assert_eq!(h1.await.unwrap(), Frame::ok());
        assert_eq!(h2.await.unwrap(), Frame::ok());
        assert_unchanged(&cl.coord, 3).await;
        let st = status_text(&cl.coord).await;
        assert!(st.contains("nodes: 5\n"), "{st}");

        let mut c = connect_retry(&cl.routers[1]).await;
        for (k, v) in &strings {
            assert_eq!(cmd(&mut c, &["GET", k]).await, Frame::bulk(v.clone()), "{k}");
        }
        for (k, vals) in &lists {
            assert_eq!(cmd(&mut c, &["LRANGE", k, "0", "-1"]).await, bulks(vals), "{k}");
        }
        let mut members = cl.nodes.clone();
        members.extend([d, e]);
        assert_eq!(total_keys(&members).await, 600);
    })
    .await
}

// ---------------------------------------------------------------- 7

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_during_change() {
    limit(60, async {
        let cl = cluster(3).await;
        // Wait for start-up SETRING, then load 5000 keys straight onto their owners.
        assert_unchanged(&cl.coord, 1).await;
        let mut pool = Pool::default();
        for i in 0..5000 {
            let k = format!("big:{i}");
            let owner = cl.r1.owner(k.as_bytes()).unwrap().to_string();
            let reply = pool.cmd(&owner, &["SET", &k, "value"]).await;
            if reply != Frame::ok() {
                // start-up SETRING not yet applied on that node; retry until it is
                tokio::time::sleep(Duration::from_millis(50)).await;
                assert_eq!(pool.cmd(&owner, &["SET", &k, "value"]).await, Frame::ok());
            }
        }
        let d = start_node().await;
        let stop = Arc::new(AtomicBool::new(false));
        let poller = {
            let (coord, stop) = (cl.coord.clone(), stop.clone());
            tokio::spawn(async move {
                let mut c = connect_retry(&coord).await;
                let mut saw_phase = false;
                while !stop.load(Ordering::SeqCst) {
                    match cmd(&mut c, &["CLUSTER.STATUS"]).await {
                        Frame::Bulk(b) => {
                            if String::from_utf8_lossy(&b).contains("phase:") {
                                saw_phase = true;
                            }
                        }
                        other => panic!("status errored: {other:?}"),
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                saw_phase
            })
        };
        assert_eq!(one(&cl.coord, &["CLUSTER.ADDNODE", &d]).await, Frame::ok());
        stop.store(true, Ordering::SeqCst);
        let saw = poller.await.unwrap();
        eprintln!("status snapshot with a phase observed: {saw}");
        assert_unchanged(&cl.coord, 2).await;
    })
    .await
}

/// A list arrives in parts; a delayed duplicate of an early part must not truncate or change it.
#[tokio::test]
async fn split_list_import_is_idempotent_for_delayed_duplicates() {
    let n = start_node().await;
    let r1 = Ring::new(1, 100, vec![n.clone()]);
    let r2 = r1.with_node("127.0.0.1:1");
    assert_eq!(setring(&n, &r1).await, Frame::ok());
    assert_eq!(prepare(&n, &r2).await, Frame::ok());
    let key = (0..10_000).map(|i| format!("l{i}")).find(|k| r2.owner(k.as_bytes()) == Some(n.as_str())).unwrap();
    let part = |offset: &str, items: &[&str]| -> Vec<String> {
        let mut v: Vec<String> = ["NODE.IMPORT", "2", key.as_str(), "l", offset].map(String::from).to_vec();
        v.push(items.len().to_string());
        v.extend(items.iter().map(|s| s.to_string()));
        v
    };
    let send = |args: Vec<String>| {
        let n = n.clone();
        async move { one(&n, &args.iter().map(String::as_str).collect::<Vec<_>>()).await }
    };
    let want = bulks(&["a", "b", "c", "d"].map(String::from));
    assert_eq!(send(part("0", &["a", "b"])).await, Frame::Integer(1));
    assert_eq!(send(part("2", &["c", "d"])).await, Frame::Integer(1));
    assert_eq!(one(&n, &["LRANGE", &key, "0", "-1"]).await, want);
    // The first part again, after the second.
    assert_eq!(send(part("0", &["a", "b"])).await, Frame::Integer(1));
    assert_eq!(one(&n, &["LRANGE", &key, "0", "-1"]).await, want);
    // A part that would leave a hole is refused and applies nothing.
    let reply = send(part("9", &["z"])).await;
    assert!(err_text(&reply).contains("import gap"), "{reply:?}");
    assert_eq!(one(&n, &["LLEN", &key]).await, Frame::Integer(4));
}
