use clap::Parser;
use cluster::ring::Ring;
use tokio::net::TcpListener;

/// The cluster coordinator.
#[derive(Parser)]
struct Args {
    #[arg(short, long, default_value_t = 7000)]
    port: u16,
    #[arg(short, long, default_value = "127.0.0.1")]
    bind: String,
    /// Virtual nodes per storage node.
    #[arg(long, default_value_t = 100)]
    vnodes: u32,
    /// Initial member (repeatable).
    #[arg(long = "node")]
    nodes: Vec<String>,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    eprintln!("coordinator listening on {}", listener.local_addr()?);
    let ring = Ring::new(1, args.vnodes, args.nodes);
    tokio::select! {
        result = cluster::coordinator::run(listener, ring) => result,
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}
