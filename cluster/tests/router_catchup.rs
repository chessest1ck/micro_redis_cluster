mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use cluster::ring::Ring;
use cluster::{coordinator, router};
use common::*;
use micro_redis::Frame;

type SharedRing = Arc<Mutex<Ring>>;

async fn start_coordinator(ring: Ring) -> (String, SharedRing) {
    let shared: SharedRing = Arc::new(Mutex::new(ring));
    let (l, addr) = bind().await;
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    tokio::spawn(coordinator::run_shared(l, shared.clone(), lock));
    (addr, shared)
}

async fn start_router(coordinator: &str) -> String {
    let (l, addr) = bind().await;
    tokio::spawn(router::run(l, coordinator.to_string(), Duration::from_secs(3600)));
    // Wait until it has fetched the ring and serves.
    assert_eq!(one(&addr, &["PING"]).await, Frame::Simple("PONG".into()));
    addr
}

fn set_ring(shared: &SharedRing, ring: &Ring) {
    *shared.lock().unwrap() = ring.clone();
}

async fn prepare_all(nodes: &[String], ring: &Ring) {
    for n in nodes {
        assert_eq!(prepare(n, ring).await, Frame::ok());
    }
}

/// Add an empty node `new` to a configured cluster the way Task 3 will.
async fn add_empty(old: &[String], new: &str, r_old: &Ring, shared: &SharedRing) -> Ring {
    let r_new = r_old.with_node(new);
    let mut all = old.to_vec();
    all.push(new.to_string());
    prepare_all(&all, &r_new).await;
    assert_eq!(commit(new, r_new.epoch).await, Frame::ok());
    set_ring(shared, &r_new);
    for n in old {
        assert_eq!(commit(n, r_new.epoch).await, Frame::ok());
    }
    r_new
}

async fn three_nodes() -> (Vec<String>, Ring) {
    let mut v = Vec::new();
    for _ in 0..3 {
        v.push(start_node().await);
    }
    let r1 = Ring::new(1, 100, v.clone());
    for n in &v {
        assert_eq!(setring(n, &r1).await, Frame::ok());
    }
    (v, r1)
}

#[tokio::test]
async fn moved_catch_up() {
    let (abc, r1) = three_nodes().await;
    let (coord, shared) = start_coordinator(r1.clone()).await;
    let router = start_router(&coord).await;
    let d = start_node().await;
    let r2 = add_empty(&abc, &d, &r1, &shared).await;

    let mut c = connect_retry(&router).await;
    for i in 0..200 {
        assert_eq!(cmd(&mut c, &["SET", &format!("k{i}"), &format!("v{i}")]).await, Frame::ok());
    }
    for i in 0..200 {
        assert_eq!(cmd(&mut c, &["GET", &format!("k{i}")]).await, Frame::bulk(format!("v{i}")));
    }
    let mut pool = Pool::default();
    for i in 0..200 {
        let key = format!("k{i}");
        let owner = r2.owner(key.as_bytes()).unwrap();
        assert_eq!(pool.cmd(owner, &["GET", &key]).await, Frame::bulk(format!("v{i}")));
    }
}

#[tokio::test]
async fn tryagain_waits_for_commit() {
    let (abc, r1) = three_nodes().await;
    let (coord, shared) = start_coordinator(r1.clone()).await;
    let router = start_router(&coord).await;
    let d = start_node().await;
    let r2 = add_empty(&abc, &d, &r1, &shared).await;
    let mut cur = abc.clone();
    cur.push(d.clone());

    let e = start_node().await;
    let r3 = r2.with_node(&e);
    let mut all = cur.clone();
    all.push(e.clone());
    prepare_all(&all, &r3).await;
    let key = (0..10_000)
        .map(|i| format!("m{i}"))
        .find(|k| r3.owner(k.as_bytes()) == Some(e.as_str()))
        .expect("some key moves to E");

    let (k2, router2) = (key.clone(), router.clone());
    let handle = tokio::spawn(async move { one(&router2, &["SET", &k2, "v"]).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!handle.is_finished(), "SET completed while its key was frozen");

    assert_eq!(commit(&e, 3).await, Frame::ok());
    set_ring(&shared, &r3);
    for n in &cur {
        assert_eq!(commit(n, 3).await, Frame::ok());
    }
    let reply = tokio::time::timeout(Duration::from_secs(2), handle).await.unwrap().unwrap();
    assert_eq!(reply, Frame::ok());
    assert_eq!(one(&e, &["GET", &key]).await, Frame::bulk("v"));
}

#[tokio::test]
async fn empty_ring_waits_instead_of_erroring() {
    let (coord, shared) = start_coordinator(Ring::new(1, 100, vec![])).await;
    let router = start_router(&coord).await;
    let r2router = router.clone();
    let handle = tokio::spawn(async move { one(&r2router, &["GET", "k"]).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!handle.is_finished(), "router answered on an empty ring");

    let n = start_node().await;
    let ring = Ring::new(2, 100, vec![n.clone()]);
    assert_eq!(setring(&n, &ring).await, Frame::ok());
    set_ring(&shared, &ring);
    let reply = tokio::time::timeout(Duration::from_secs(2), handle).await.unwrap().unwrap();
    assert_eq!(reply, Frame::Null);
}

#[tokio::test]
async fn unreachable_node_triggers_refresh() {
    let a = start_node().await;
    let x = {
        let (l, addr) = bind().await;
        drop(l);
        addr
    };
    let ra = Ring::new(10, 100, vec![a.clone(), x.clone()]);
    assert_eq!(setring(&a, &ra).await, Frame::ok());
    let key = (0..10_000)
        .map(|i| format!("u{i}"))
        .find(|k| ra.owner(k.as_bytes()) == Some(x.as_str()))
        .unwrap();
    let (coord, shared) = start_coordinator(ra.clone()).await;
    let router = start_router(&coord).await;

    let rb = Ring::new(11, 100, vec![a.clone()]);
    assert_eq!(setring(&a, &rb).await, Frame::ok());
    set_ring(&shared, &rb);

    let reply = tokio::time::timeout(Duration::from_secs(2), one(&router, &["SET", &key, "v"])).await.unwrap();
    assert_eq!(reply, Frame::ok());
    assert_eq!(one(&a, &["GET", &key]).await, Frame::bulk("v"));
}
