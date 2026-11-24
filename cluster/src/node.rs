//! Storage node: a micro-redis server plus `NODE.DBSIZE`.

use std::io;
use std::time::Duration;

use micro_redis::cmd::Command;
use micro_redis::connection::Connection;
use micro_redis::{Db, Frame};
use tokio::net::{TcpListener, TcpStream};

use crate::wire::args_of;

pub async fn run(listener: TcpListener, db: Db) -> io::Result<()> {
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
        let db = db.clone();
        tokio::spawn(async move {
            if let Err(e) = serve(socket, db).await {
                if !matches!(e.kind(), io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe) {
                    eprintln!("connection error: {e}");
                }
            }
        });
    }
}

async fn serve(socket: TcpStream, db: Db) -> io::Result<()> {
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
        let is_dbsize = args_of(&request).is_some_and(|a| {
            a.len() == 1 && String::from_utf8_lossy(&a[0]).eq_ignore_ascii_case("NODE.DBSIZE")
        });
        let reply = if is_dbsize {
            Frame::Integer(db.with_data(|m| m.len() as i64))
        } else {
            match Command::parse(request) {
                Ok(cmd) => cmd.execute(&db),
                Err(err) => err,
            }
        };
        conn.write_frame(&reply).await?;
    }
}
