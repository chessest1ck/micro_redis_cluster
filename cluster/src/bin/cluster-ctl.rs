use std::process::ExitCode;

use clap::{Parser, Subcommand};
use cluster::wire::{call, frame_to_string};
use micro_redis::Frame;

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
    match call(&args.coordinator, &request).await {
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
