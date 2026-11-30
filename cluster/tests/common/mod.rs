#![allow(dead_code)]

use std::time::Duration;

use bytes::Bytes;
use cluster::node;
use cluster::ring::Ring;
use micro_redis::{Client, Db, Frame};
use tokio::net::TcpListener;

pub async fn bind() -> (TcpListener, String) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap().to_string();
    (l, a)
}

/// Start an unconfigured node in-process; returns its address.
pub async fn start_node() -> String {
    let (l, a) = bind().await;
    tokio::spawn(node::run(l, Db::new()));
    a
}

pub async fn connect_retry(addr: &str) -> Client {
    let mut last = None;
    for _ in 0..100 {
        match Client::connect(addr).await {
            Ok(c) => return c,
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("cannot connect to {addr}: {last:?}");
}

pub async fn cmd(c: &mut Client, args: &[&str]) -> Frame {
    c.command(args.iter().map(|a| Bytes::copy_from_slice(a.as_bytes()))).await.unwrap()
}

/// One-shot command on a fresh connection.
pub async fn one(addr: &str, args: &[&str]) -> Frame {
    let mut c = connect_retry(addr).await;
    cmd(&mut c, args).await
}

async fn with_ring(addr: &str, name: &str, ring: &Ring) -> Frame {
    let mut args = vec![name.to_string(), addr.to_string()];
    args.extend(ring.to_args());
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    one(addr, &args).await
}

pub async fn setring(addr: &str, ring: &Ring) -> Frame {
    with_ring(addr, "NODE.SETRING", ring).await
}

pub async fn prepare(addr: &str, ring: &Ring) -> Frame {
    with_ring(addr, "NODE.PREPARE", ring).await
}

pub async fn commit(addr: &str, epoch: u64) -> Frame {
    one(addr, &["NODE.COMMIT", &epoch.to_string()]).await
}

pub async fn dbsize(addr: &str) -> i64 {
    match one(addr, &["NODE.DBSIZE"]).await {
        Frame::Integer(n) => n,
        other => panic!("unexpected {other:?}"),
    }
}

pub async fn state(addr: &str) -> Vec<String> {
    let Frame::Array(items) = one(addr, &["NODE.STATE"]).await else {
        panic!("expected array");
    };
    items
        .into_iter()
        .map(|f| match f {
            Frame::Bulk(b) => String::from_utf8(b.to_vec()).unwrap(),
            other => panic!("unexpected {other:?}"),
        })
        .collect()
}

/// Cached connections, one per address, to avoid exhausting ephemeral ports.
#[derive(Default)]
pub struct Pool(std::collections::HashMap<String, Client>);

impl Pool {
    pub async fn cmd(&mut self, addr: &str, args: &[&str]) -> Frame {
        if !self.0.contains_key(addr) {
            self.0.insert(addr.to_string(), connect_retry(addr).await);
        }
        cmd(self.0.get_mut(addr).unwrap(), args).await
    }
}
