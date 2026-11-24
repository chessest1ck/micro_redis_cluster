use std::time::Duration;

use clap::Parser;
use tokio::net::TcpListener;

/// A router: Redis in front, cluster behind.
#[derive(Parser)]
struct Args {
    #[arg(short, long, default_value_t = 6379)]
    port: u16,
    #[arg(short, long, default_value = "127.0.0.1")]
    bind: String,
    #[arg(long, default_value = "127.0.0.1:7000")]
    coordinator: String,
    #[arg(long, default_value_t = 1000)]
    refresh_ms: u64,
    /// Write this process's id to the given file.
    #[arg(long)]
    pid_file: Option<String>,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    if let Some(path) = &args.pid_file {
        std::fs::write(path, std::process::id().to_string())?;
    }
    eprintln!("router listening on {}", listener.local_addr()?);
    tokio::select! {
        result = cluster::router::run(listener, args.coordinator, Duration::from_millis(args.refresh_ms)) => result,
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}
