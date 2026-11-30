//! Offline ring experiments: balance and key movement.

use std::fs;
use std::path::PathBuf;

use clap::Parser;
use cluster::ring::{key_hash, Ring};

#[derive(Parser)]
struct Args {
    /// Also write balance.csv and movement.csv into this directory.
    #[arg(long)]
    csv_dir: Option<PathBuf>,
}

fn addrs(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("127.0.0.1:{}", 7001 + i)).collect()
}

fn main() {
    let args = Args::parse();
    let mut balance_csv = String::from("vnodes,max_over_avg,min_over_avg\n");
    let mut movement_csv = String::from("change,ring,ideal,naive\n");
    let keys: Vec<String> = (0..100_000).map(|i| format!("key:{i}")).collect();
    let total = keys.len() as f64;

    println!("## Balance (5 nodes, 100000 keys)\n");
    println!("| vnodes | max/avg | min/avg |");
    println!("|-------:|--------:|--------:|");
    for vnodes in [1u32, 10, 100, 1000] {
        let ring = Ring::new(1, vnodes, addrs(5));
        let mut counts = vec![0usize; 5];
        for k in &keys {
            counts[ring.owner_index(k.as_bytes()).unwrap()] += 1;
        }
        let avg = total / 5.0;
        let max = *counts.iter().max().unwrap() as f64;
        let min = *counts.iter().min().unwrap() as f64;
        println!("| {vnodes} | {:.3} | {:.3} |", max / avg, min / avg);
        balance_csv.push_str(&format!("{vnodes},{:.6},{:.6}\n", max / avg, min / avg));
    }

    println!("\n## Movement (vnodes = 100, 5 nodes)\n");
    let before = Ring::new(1, 100, addrs(5));
    let added = before.with_node("127.0.0.1:7006");
    let removed = before.without_node("127.0.0.1:7001");
    let moved = |a: &Ring, b: &Ring| {
        keys.iter().filter(|k| a.owner(k.as_bytes()) != b.owner(k.as_bytes())).count() as f64 / total
    };
    let naive = |from: u64, to: u64| {
        keys.iter().filter(|k| key_hash(k.as_bytes()) % from != key_hash(k.as_bytes()) % to).count() as f64 / total
    };
    println!("| change | ring moved | ideal | naive hash % N |");
    println!("|--------|-----------:|------:|---------------:|");
    println!("| add 6th node (5 -> 6) | {:.4} | {:.4} | {:.4} |", moved(&before, &added), 1.0 / 6.0, naive(5, 6));
    println!("| remove node 1 (5 -> 4) | {:.4} | {:.4} | {:.4} |", moved(&before, &removed), 1.0 / 5.0, naive(5, 4));
    movement_csv.push_str(&format!("add,{:.6},{:.6},{:.6}\n", moved(&before, &added), 1.0 / 6.0, naive(5, 6)));
    movement_csv.push_str(&format!("remove,{:.6},{:.6},{:.6}\n", moved(&before, &removed), 1.0 / 5.0, naive(5, 4)));

    if let Some(dir) = args.csv_dir {
        fs::create_dir_all(&dir).expect("create csv dir");
        fs::write(dir.join("balance.csv"), balance_csv).expect("write balance.csv");
        fs::write(dir.join("movement.csv"), movement_csv).expect("write movement.csv");
    }
}
