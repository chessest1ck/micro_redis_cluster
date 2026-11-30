//! Small helpers around micro-redis frames and clients.

use std::io;

use bytes::Bytes;
use micro_redis::{Client, Frame};

/// An array of bulk strings, as a vector.
pub fn args_of(frame: &Frame) -> Option<Vec<Bytes>> {
    let Frame::Array(items) = frame else {
        return None;
    };
    items
        .iter()
        .map(|item| match item {
            Frame::Bulk(b) => Some(b.clone()),
            _ => None,
        })
        .collect()
}

/// One-shot call: connect, send, return the reply.
pub async fn call(addr: &str, args: &[&str]) -> io::Result<Frame> {
    let mut client = Client::connect(addr).await?;
    client.command(args.iter().map(|a| Bytes::copy_from_slice(a.as_bytes()))).await
}

/// Send a command with arbitrary byte arguments on an existing client.
pub async fn call_bytes(client: &mut Client, args: Vec<Bytes>) -> io::Result<Frame> {
    client.command(args).await
}

/// Human-readable rendering of a reply.
pub fn frame_to_string(f: &Frame) -> String {
    match f {
        Frame::Simple(s) => s.clone(),
        Frame::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
        Frame::Integer(i) => i.to_string(),
        Frame::Error(e) => format!("(error) {e}"),
        Frame::Null | Frame::NullArray => "(nil)".to_string(),
        Frame::Array(items) => items.iter().map(frame_to_string).collect::<Vec<_>>().join("\n"),
    }
}
