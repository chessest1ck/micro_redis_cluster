use clap::Parser;
use micro_redis::Db;
use tokio::net::TcpListener;

/// A storage node.
#[derive(Parser)]
struct Args {
    #[arg(short, long, default_value_t = 7001)]
    port: u16,
    #[arg(short, long, default_value = "127.0.0.1")]
    bind: String,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    eprintln!("node listening on {}", listener.local_addr()?);
    tokio::select! {
        result = cluster::node::run(listener, Db::new()) => result,
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}
