//! Coordinator: holds the ring and answers `CLUSTER.*` commands.

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use micro_redis::connection::Connection;
use micro_redis::Frame;
use tokio::net::{TcpListener, TcpStream};

use crate::ring::Ring;
use crate::wire::{args_of, call};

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
    _change_lock: Arc<tokio::sync::Mutex<()>>,
) -> io::Result<()> {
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
        let ring = ring.clone();
        tokio::spawn(async move {
            if let Err(e) = serve(socket, ring).await {
                if !matches!(e.kind(), io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe) {
                    eprintln!("connection error: {e}");
                }
            }
        });
    }
}

async fn serve(socket: TcpStream, ring: Arc<Mutex<Ring>>) -> io::Result<()> {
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
        let reply = handle(&request, &ring).await;
        conn.write_frame(&reply).await?;
    }
}

async fn handle(request: &Frame, ring: &Mutex<Ring>) -> Frame {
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
            let snapshot = ring.lock().unwrap_or_else(|p| p.into_inner()).clone();
            Frame::Array(snapshot.to_args().into_iter().map(Frame::bulk).collect())
        }
        "cluster.status" => {
            let snapshot = ring.lock().unwrap_or_else(|p| p.into_inner()).clone();
            Frame::bulk(status(&snapshot).await)
        }
        "cluster.addnode" | "cluster.removenode" => {
            Frame::error("ERR live membership changes are not implemented yet (migration protocol pending)")
        }
        _ => Frame::error(format!("ERR unknown command '{name}'")),
    }
}

async fn status(ring: &Ring) -> String {
    let mut out = format!(
        "epoch: {}\nvnodes: {}\nchange: none\nnodes: {}\n",
        ring.epoch,
        ring.vnodes,
        ring.nodes.len()
    );
    for addr in &ring.nodes {
        let keys = match call(addr, &["NODE.DBSIZE"]).await {
            Ok(Frame::Integer(n)) => n.to_string(),
            _ => "?".to_string(),
        };
        out.push_str(&format!("  {addr}  keys={keys}\n"));
    }
    out
}
