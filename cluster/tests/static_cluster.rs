use std::time::Duration;

use bytes::Bytes;
use cluster::ring::Ring;
use cluster::{coordinator, node, router};
use micro_redis::{Client, Db, Frame};
use tokio::net::TcpListener;

struct Cluster {
    nodes: Vec<String>,
    coordinator: String,
    routers: Vec<String>,
    ring: Ring,
}

async fn bind() -> (TcpListener, String) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap().to_string();
    (l, a)
}

async fn start() -> Cluster {
    let mut nodes = Vec::new();
    for _ in 0..3 {
        let (l, a) = bind().await;
        tokio::spawn(node::run(l, Db::new()));
        nodes.push(a);
    }
    let ring = Ring::new(1, 100, nodes.clone());
    let (l, coordinator) = bind().await;
    tokio::spawn(coordinator::run(l, ring.clone()));
    let mut routers = Vec::new();
    for _ in 0..2 {
        let (l, a) = bind().await;
        tokio::spawn(router::run(l, coordinator.clone(), Duration::from_millis(100)));
        routers.push(a);
    }
    // Wait until the coordinator has configured every node (ring epoch 1).
    for n in &nodes {
        let mut c = connect_retry(n).await;
        let mut ok = false;
        for _ in 0..100 {
            if let Frame::Array(items) = cmd(&mut c, &["NODE.STATE"]).await {
                if items.get(1) == Some(&Frame::bulk("1")) {
                    ok = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(ok, "node {n} never got ring epoch 1");
    }
    // Routers fetch the ring on start; wait until they answer.
    for r in &routers {
        let mut c = connect_retry(r).await;
        assert_eq!(cmd(&mut c, &["PING"]).await, Frame::Simple("PONG".into()));
    }
    Cluster { nodes, coordinator, routers, ring }
}

async fn connect_retry(addr: &str) -> Client {
    for _ in 0..100 {
        if let Ok(c) = Client::connect(addr).await {
            return c;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("cannot connect to {addr}");
}

async fn cmd(c: &mut Client, args: &[&str]) -> Frame {
    c.command(args.iter().map(|a| Bytes::copy_from_slice(a.as_bytes()))).await.unwrap()
}

fn is_error(f: &Frame, prefix: &str) -> bool {
    matches!(f, Frame::Error(e) if e.starts_with(prefix))
}

#[tokio::test]
async fn set_via_a_get_via_b() {
    let cl = start().await;
    let mut a = connect_retry(&cl.routers[0]).await;
    let mut b = connect_retry(&cl.routers[1]).await;
    for i in 0..200 {
        assert_eq!(cmd(&mut a, &["SET", &format!("k{i}"), &format!("v{i}")]).await, Frame::ok());
    }
    for i in 0..200 {
        assert_eq!(cmd(&mut b, &["GET", &format!("k{i}")]).await, Frame::bulk(format!("v{i}")));
    }
}

#[tokio::test]
async fn each_key_lives_only_on_its_owner() {
    let cl = start().await;
    let mut a = connect_retry(&cl.routers[0]).await;
    for i in 0..200 {
        cmd(&mut a, &["SET", &format!("k{i}"), "x"]).await;
    }
    let mut direct = Vec::new();
    for n in &cl.nodes {
        direct.push(connect_retry(n).await);
    }
    for i in 0..200 {
        let key = format!("k{i}");
        let owner = cl.ring.owner(key.as_bytes()).unwrap();
        for (idx, c) in direct.iter_mut().enumerate() {
            let reply = cmd(c, &["GET", &key]).await;
            if cl.nodes[idx] == owner {
                assert_eq!(reply, Frame::bulk("x"));
            } else {
                assert_eq!(reply, Frame::error("MOVED 1"));
            }
        }
    }
}

#[tokio::test]
async fn lists_and_exists() {
    let cl = start().await;
    let mut a = connect_retry(&cl.routers[0]).await;
    assert_eq!(cmd(&mut a, &["RPUSH", "l", "a", "b"]).await, Frame::Integer(2));
    assert_eq!(cmd(&mut a, &["LPUSH", "l", "z"]).await, Frame::Integer(3));
    assert_eq!(cmd(&mut a, &["LLEN", "l"]).await, Frame::Integer(3));
    assert_eq!(
        cmd(&mut a, &["LRANGE", "l", "0", "-1"]).await,
        Frame::Array(vec![Frame::bulk("z"), Frame::bulk("a"), Frame::bulk("b")])
    );
    // Keys chosen to span at least two nodes.
    let keys: Vec<String> = (0..20).map(|i| format!("e{i}")).collect();
    let owners: std::collections::HashSet<_> = keys.iter().map(|k| cl.ring.owner(k.as_bytes()).unwrap()).collect();
    assert!(owners.len() >= 2);
    for k in &keys {
        cmd(&mut a, &["SET", k, "1"]).await;
    }
    let mut args = vec!["EXISTS"];
    args.extend(keys.iter().map(|k| k.as_str()));
    args.push("missing");
    args.push("e0");
    assert_eq!(cmd(&mut a, &args).await, Frame::Integer(21));
}

#[tokio::test]
async fn basic_commands_and_errors() {
    let cl = start().await;
    let mut a = connect_retry(&cl.routers[0]).await;
    assert_eq!(cmd(&mut a, &["PING"]).await, Frame::Simple("PONG".into()));
    assert_eq!(cmd(&mut a, &["SELECT", "0"]).await, Frame::ok());
    assert!(is_error(&cmd(&mut a, &["SELECT", "1"]).await, "ERR DB index"));
    assert!(is_error(&cmd(&mut a, &["BLPOP", "l", "0"]).await, "ERR unknown command"));
    cmd(&mut a, &["SET", "s", "v"]).await;
    assert!(is_error(&cmd(&mut a, &["RPUSH", "s", "a"]).await, "WRONGTYPE"));
}

#[tokio::test]
async fn coordinator_status_and_addnode() {
    let cl = start().await;
    let mut a = connect_retry(&cl.routers[0]).await;
    for i in 0..100 {
        cmd(&mut a, &["SET", &format!("k{i}"), "x"]).await;
    }
    let mut co = connect_retry(&cl.coordinator).await;
    let Frame::Bulk(status) = cmd(&mut co, &["CLUSTER.STATUS"]).await else {
        panic!("expected bulk status");
    };
    let status = String::from_utf8(status.to_vec()).unwrap();
    assert!(status.contains("epoch: 1"), "{status}");
    let mut total = 0;
    for n in &cl.nodes {
        let mut direct = connect_retry(n).await;
        let Frame::Integer(count) = cmd(&mut direct, &["NODE.DBSIZE"]).await else {
            panic!("expected integer");
        };
        total += count;
        assert!(status.contains(&format!("{n}  keys={count}")), "{status}");
    }
    assert_eq!(total, 100);
    assert!(is_error(&cmd(&mut co, &["CLUSTER.ADDNODE", "127.0.0.1:9999"]).await, "ERR live membership"));
    assert!(is_error(&cmd(&mut co, &["CLUSTER.REMOVENODE", &cl.nodes[0]]).await, "ERR live membership"));
}
