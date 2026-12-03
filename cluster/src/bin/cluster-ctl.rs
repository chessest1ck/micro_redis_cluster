use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use bytes::Bytes;
use cluster::wire::frame_to_string;
use micro_redis::{Client, Frame};

/// Control a running cluster through its coordinator.
#[derive(Parser)]
struct Args {
    #[arg(long, global = true, default_value = "127.0.0.1:7000")]
    coordinator: String,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Status,
    AddNode { addr: String },
    RemoveNode { addr: String },
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let request: Vec<&str> = match &args.command {
        Cmd::Status => vec!["CLUSTER.STATUS"],
        Cmd::AddNode { addr } => vec!["CLUSTER.ADDNODE", addr],
        Cmd::RemoveNode { addr } => vec!["CLUSTER.REMOVENODE", addr],
    };
    // Check that a coordinator is really there before sending the real command: another
    // service (for example macOS AirPlay on port 7000) may accept the connection and never answer.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut client = loop {
        let attempt = tokio::time::timeout(Duration::from_secs(1), async {
            let mut c = Client::connect(args.coordinator.as_str()).await.map_err(|e| e.to_string())?;
            match c.command([Bytes::from_static(b"PING")]).await {
                Ok(Frame::Simple(s)) if s == "PONG" => Ok(c),
                Ok(other) => Err(format!("unexpected reply to PING: {}", frame_to_string(&other))),
                Err(e) => Err(e.to_string()),
            }
        })
        .await;
        let problem = match attempt {
            Ok(Ok(c)) => break c,
            Ok(Err(e)) => e,
            Err(_) => "no reply to PING; is something else listening there?".to_string(),
        };
        if Instant::now() + Duration::from_millis(200) >= deadline {
            eprintln!("cannot reach coordinator {}: {problem}", args.coordinator);
            return ExitCode::from(2);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    match client.command(request.iter().map(|a| Bytes::copy_from_slice(a.as_bytes()))).await {
        Ok(Frame::Error(e)) => {
            eprintln!("(error) {e}");
            ExitCode::from(1)
        }
        Ok(reply) => {
            println!("{}", frame_to_string(&reply).trim_end());
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("cannot reach coordinator {}: {e}", args.coordinator);
            ExitCode::from(2)
        }
    }
}
