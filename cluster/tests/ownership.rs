mod common;

use cluster::ring::Ring;
use common::*;
use micro_redis::Frame;

fn is_error(f: &Frame, prefix: &str) -> bool {
    matches!(f, Frame::Error(e) if e.starts_with(prefix))
}

async fn nodes(n: usize) -> Vec<String> {
    let mut v = Vec::new();
    for _ in 0..n {
        v.push(start_node().await);
    }
    v
}

#[tokio::test]
async fn unconfigured_node_answers_tryagain() {
    let a = start_node().await;
    let mut c = connect_retry(&a).await;
    assert_eq!(cmd(&mut c, &["GET", "k"]).await, Frame::error("TRYAGAIN"));
    assert_eq!(cmd(&mut c, &["SET", "k", "v"]).await, Frame::error("TRYAGAIN"));
    assert_eq!(cmd(&mut c, &["PING"]).await, Frame::Simple("PONG".into()));
}

#[tokio::test]
async fn owner_serves_and_others_say_moved() {
    let ns = nodes(3).await;
    let ring = Ring::new(1, 100, ns.clone());
    for n in &ns {
        assert_eq!(setring(n, &ring).await, Frame::ok());
    }
    let mut conns = Vec::new();
    for n in &ns {
        conns.push(connect_retry(n).await);
    }
    for i in 0..200 {
        let key = format!("k{i}");
        let owner = ring.owner(key.as_bytes()).unwrap();
        for (idx, c) in conns.iter_mut().enumerate() {
            if ns[idx] == owner {
                assert_eq!(cmd(c, &["SET", &key, "v"]).await, Frame::ok());
                assert_eq!(cmd(c, &["GET", &key]).await, Frame::bulk("v"));
            } else {
                assert_eq!(cmd(c, &["SET", &key, "v"]).await, Frame::error("MOVED 1"));
                assert_eq!(cmd(c, &["GET", &key]).await, Frame::error("MOVED 1"));
            }
        }
    }
}

#[tokio::test]
async fn prepare_freezes_moving_keys_and_commit_flips() {
    let mut pool = Pool::default();
    let abc = nodes(3).await;
    let d = start_node().await;
    let r1 = Ring::new(1, 100, abc.clone());
    let r2 = r1.with_node(&d);
    for n in &abc {
        assert_eq!(setring(n, &r1).await, Frame::ok());
    }
    let keys: Vec<String> = (0..300).map(|i| format!("key{i}")).collect();
    for k in &keys {
        let owner = r1.owner(k.as_bytes()).unwrap();
        assert_eq!(pool.cmd(owner, &["SET", k, "v"]).await, Frame::ok());
    }
    let mut all = abc.clone();
    all.push(d.clone());
    for n in &all {
        assert_eq!(prepare(n, &r2).await, Frame::ok());
    }
    let moving: Vec<&String> =
        keys.iter().filter(|k| r1.owner(k.as_bytes()) != r2.owner(k.as_bytes())).collect();
    assert!(!moving.is_empty() && moving.len() < keys.len());
    for k in &keys {
        let old = r1.owner(k.as_bytes()).unwrap();
        let new = r2.owner(k.as_bytes()).unwrap();
        if old != new {
            for n in [old, new] {
                assert_eq!(pool.cmd(n, &["GET", k]).await, Frame::error("TRYAGAIN"));
                assert_eq!(pool.cmd(n, &["SET", k, "w"]).await, Frame::error("TRYAGAIN"));
                assert_eq!(pool.cmd(n, &["RPUSH", k, "x"]).await, Frame::error("TRYAGAIN"));
            }
        } else {
            assert_eq!(pool.cmd(old, &["GET", k]).await, Frame::bulk("v"));
        }
    }
    let before: Vec<i64> = {
        let mut v = Vec::new();
        for n in &abc {
            v.push(dbsize(n).await);
        }
        v
    };
    assert_eq!(commit(&d, 2).await, Frame::ok());
    for n in &abc {
        assert_eq!(commit(n, 2).await, Frame::ok());
    }
    for (i, n) in abc.iter().enumerate() {
        let lost = moving.iter().filter(|k| r1.owner(k.as_bytes()) == Some(n.as_str())).count() as i64;
        assert_eq!(dbsize(n).await, before[i] - lost, "node {n}");
    }
    for k in &keys {
        let old = r1.owner(k.as_bytes()).unwrap();
        let new = r2.owner(k.as_bytes()).unwrap();
        if old != new {
            assert_eq!(pool.cmd(old, &["GET", k]).await, Frame::error("MOVED 2"));
            // New owner serves (empty: nothing was imported).
            assert_eq!(pool.cmd(new, &["GET", k]).await, Frame::Null);
        } else {
            assert_eq!(pool.cmd(old, &["GET", k]).await, Frame::bulk("v"));
        }
    }
}

#[tokio::test]
async fn idempotency() {
    let abc = nodes(3).await;
    let d = start_node().await;
    let r1 = Ring::new(1, 100, abc.clone());
    let r2 = r1.with_node(&d);
    for n in &abc {
        setring(n, &r1).await;
    }
    let mut all = abc.clone();
    all.push(d.clone());
    for n in &all {
        assert_eq!(prepare(n, &r2).await, Frame::ok());
    }
    for n in &all {
        assert_eq!(commit(n, 2).await, Frame::ok());
    }
    let a = &abc[0];
    // Late PREPARE for a committed epoch: no-op, nothing frozen.
    assert_eq!(prepare(a, &r2).await, Frame::ok());
    assert_eq!(state(a).await, vec![a.clone(), "2".into(), "0".into()]);
    let k = (0..1000).map(|i| format!("s{i}")).find(|k| r2.owner(k.as_bytes()) == Some(a.as_str())).unwrap();
    assert_eq!(one(a, &["SET", &k, "v"]).await, Frame::ok());
    // Second COMMIT is a no-op.
    assert_eq!(commit(a, 2).await, Frame::ok());
    assert_eq!(one(a, &["GET", &k]).await, Frame::bulk("v"));
    // COMMIT without prepare.
    assert!(is_error(&commit(a, 5).await, "ERR"));
    // Older SETRING is refused and changes nothing.
    assert!(is_error(&setring(a, &r1).await, "ERR stale ring"));
    assert_eq!(state(a).await, vec![a.clone(), "2".into(), "0".into()]);
}

#[tokio::test]
async fn exists_with_many_keys_is_an_error_on_a_node() {
    let a = start_node().await;
    let ring = Ring::new(1, 100, vec![a.clone()]);
    setring(&a, &ring).await;
    assert!(is_error(&one(&a, &["EXISTS", "a", "b"]).await, "ERR"));
    assert_eq!(one(&a, &["EXISTS", "a"]).await, Frame::Integer(0));
}
