//! Latency during a node add: drives SET/GET through routers for keys that will move and keys that won't.
//!
//! The load is open loop. Every client has a fixed schedule: request `n` is due at
//! `t0 + stagger + n * interval`, whatever happened to the earlier requests, so a stall shows up
//! as queueing delay instead of silently lowering the offered rate (no coordinated omission).
//! A client that is idle before the due time sleeps until it and measures from the actual send;
//! a client that is already late sends at once and measures from the due time.

use std::collections::BTreeMap;
use std::io::Write;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use cluster::ring::Ring;
use cluster::wire::call;
use hdrhistogram::Histogram;
use micro_redis::{Client, Frame};

#[derive(Parser)]
struct Args {
    /// Router address (repeatable).
    #[arg(long = "router", default_value = "127.0.0.1:6379")]
    routers: Vec<String>,
    #[arg(long, default_value = "127.0.0.1:7000")]
    coordinator: String,
    /// An already-running, empty node to add.
    #[arg(long)]
    new_node: String,
    #[arg(long, default_value_t = 200_000)]
    preload: usize,
    /// Clients per key class. Each client only touches one class, so a client stalled on a
    /// moving key can't hold back stable-key requests (the classes are measured independently).
    #[arg(long, default_value_t = 32)]
    clients: usize,
    /// Interval between two requests of one client (its schedule is fixed). The offered rate per
    /// class is `clients * 1000 / interval_ms` requests per second.
    #[arg(long, default_value_t = 4)]
    interval_ms: u64,
    /// Keys per class in the working set.
    #[arg(long, default_value_t = 2000)]
    working_set: usize,
    #[arg(long, default_value_t = 5)]
    baseline_secs: u64,
    #[arg(long, default_value_t = 3)]
    after_secs: u64,
    /// Write every sample here.
    #[arg(long)]
    csv: Option<String>,
    /// Write `add_start_ms,add_end_ms` here.
    #[arg(long)]
    window_csv: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Moving,
    Stable,
}

impl Class {
    fn name(self) -> &'static str {
        match self {
            Class::Moving => "moving",
            Class::Stable => "stable",
        }
    }
}

struct Sample {
    /// Due time, microseconds since t0.
    start_us: u64,
    /// Completion time, microseconds since t0.
    end_us: u64,
    class: Class,
    set: bool,
    latency_us: u64,
    ok: bool,
}

fn xorshift(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

async fn fetch_ring(coordinator: &str) -> Result<Ring, String> {
    match call(coordinator, &["CLUSTER.RING"]).await {
        Ok(Frame::Array(items)) => {
            let args: Vec<_> = items
                .into_iter()
                .filter_map(|f| if let Frame::Bulk(b) = f { Some(b) } else { None })
                .collect();
            Ring::from_args(&args)
        }
        Ok(other) => Err(format!("unexpected reply: {other:?}")),
        Err(e) => Err(e.to_string()),
    }
}

async fn preload(args: &Args) -> Result<(), String> {
    let next = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut handles = Vec::new();
    for c in 0..args.clients.max(1).min(8) {
        let router = args.routers[c % args.routers.len()].clone();
        let next = next.clone();
        let total = args.preload;
        handles.push(tokio::spawn(async move {
            let mut client = Client::connect(router.as_str()).await.map_err(|e| format!("connect {router}: {e}"))?;
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= total {
                    return Ok::<(), String>(());
                }
                let reply = client
                    .command(["SET".to_string(), format!("key:{i}"), format!("{i:016}")])
                    .await
                    .map_err(|e| format!("preload key:{i}: {e}"))?;
                if !matches!(&reply, Frame::Simple(s) if s == "OK") {
                    return Err(format!("preload key:{i}: unexpected reply {reply:?}"));
                }
            }
        }));
    }
    for h in handles {
        h.await.map_err(|e| e.to_string())??;
    }
    Ok(())
}

/// One open-loop client. Runs every request due up to `stop_at_us` (microseconds since `t0`,
/// `u64::MAX` while running), including the backlog still owed when the stop is announced.
#[allow(clippy::too_many_arguments)]
async fn worker(
    router: String,
    class: Class,
    keys: Arc<[Vec<String>; 2]>,
    stop_at_us: Arc<AtomicU64>,
    t0: Instant,
    seed: u64,
    stagger_us: u64,
    interval_us: u64,
) -> Vec<Sample> {
    let mut samples = Vec::new();
    let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut client = Client::connect(router.as_str()).await.ok();
    let mut counter: u64 = 0;
    let mut n: u64 = 0;
    loop {
        let due_us = stagger_us + n * interval_us;
        if due_us > stop_at_us.load(Ordering::Relaxed) {
            break;
        }
        let due = t0 + Duration::from_micros(due_us);
        let idle = Instant::now() < due;
        if idle {
            tokio::time::sleep_until(tokio::time::Instant::from_std(due)).await;
            // The stop may have been announced while sleeping.
            if due_us > stop_at_us.load(Ordering::Relaxed) {
                break;
            }
        }
        let set = n % 2 == 0;
        n += 1;
        let set_keys = &keys[class as usize];
        let key = &set_keys[(xorshift(&mut rng) % set_keys.len() as u64) as usize];
        // Idle (on time): the timer's overshoot is not queueing, measure from the real send.
        // Late: the request has been waiting since it was due.
        let sent = Instant::now();
        let origin = if idle { sent } else { due };
        if client.is_none() {
            client = Client::connect(router.as_str()).await.ok();
        }
        let ok = match client.as_mut() {
            None => false,
            Some(c) => {
                let result = if set {
                    counter += 1;
                    c.command(["SET".to_string(), key.clone(), counter.to_string()]).await
                } else {
                    c.command(["GET".to_string(), key.clone()]).await
                };
                match result {
                    Ok(Frame::Simple(s)) if set && s == "OK" => true,
                    Ok(Frame::Bulk(_)) if !set => true,
                    Ok(_) => false,
                    Err(_) => {
                        client = None;
                        false
                    }
                }
            }
        };
        let done = Instant::now();
        let latency_us = done.duration_since(origin).as_micros() as u64;
        let end_us = done.duration_since(t0).as_micros() as u64;
        samples.push(Sample { start_us: due_us, end_us, class, set, latency_us, ok });
        if client.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    samples
}

fn ms(us: u64) -> String {
    format!("{:.2}", us as f64 / 1000.0)
}

async fn run(args: Args) -> Result<bool, String> {
    if args.routers.is_empty() {
        return Err("need at least one --router".into());
    }
    let ring = fetch_ring(&args.coordinator).await.map_err(|e| format!("CLUSTER.RING: {e}"))?;
    let next_ring = ring.with_node(&args.new_node);

    eprintln!("preloading {} keys...", args.preload);
    preload(&args).await?;

    let mut moving = Vec::new();
    let mut stable = Vec::new();
    let mut moving_total = 0usize;
    for i in 0..args.preload {
        let key = format!("key:{i}");
        if ring.owner(key.as_bytes()) != next_ring.owner(key.as_bytes()) {
            moving_total += 1;
            if moving.len() < args.working_set {
                moving.push(key);
            }
        } else if stable.len() < args.working_set {
            stable.push(key);
        }
    }
    if moving.len() < args.working_set || stable.len() < args.working_set {
        return Err(format!(
            "working set too large: {} moving / {} stable keys available, need {}",
            moving.len(),
            stable.len(),
            args.working_set
        ));
    }
    let keys = Arc::new([moving, stable]);

    let stop_at_us = Arc::new(AtomicU64::new(u64::MAX));
    let t0 = Instant::now();
    let interval_us = args.interval_ms.max(1) * 1000;
    let mut handles = Vec::new();
    let per_class = args.clients.max(1);
    for c in 0..2 * per_class {
        let class = if c % 2 == 0 { Class::Moving } else { Class::Stable };
        let router = args.routers[(c / 2) % args.routers.len()].clone();
        let stagger_us = interval_us * (c / 2) as u64 / per_class as u64;
        handles.push(tokio::spawn(worker(
            router,
            class,
            keys.clone(),
            stop_at_us.clone(),
            t0,
            c as u64 + 1,
            stagger_us,
            interval_us,
        )));
    }

    eprintln!("baseline {}s...", args.baseline_secs);
    tokio::time::sleep(Duration::from_secs(args.baseline_secs)).await;
    eprintln!("adding {}...", args.new_node);
    let add_start = t0.elapsed().as_micros() as u64;
    let add_reply = call(&args.coordinator, &["CLUSTER.ADDNODE", &args.new_node]).await;
    let add_end = t0.elapsed().as_micros() as u64;
    let add_ok = matches!(&add_reply, Ok(Frame::Simple(s)) if s == "OK");
    if !add_ok {
        eprintln!("CLUSTER.ADDNODE did not reply OK: {add_reply:?}");
    }
    tokio::time::sleep(Duration::from_secs(args.after_secs)).await;
    let window_end = t0.elapsed().as_micros() as u64;
    stop_at_us.store(window_end, Ordering::Relaxed);
    let mut samples = Vec::new();
    for h in handles {
        samples.extend(h.await.map_err(|e| e.to_string())?);
    }
    samples.sort_by_key(|s| s.start_us);

    // phase index: 0 baseline, 1 during, 2 after
    let phase_of = |t: u64| if t < add_start { 0 } else if t < add_end { 1 } else { 2 };
    let phase_names = ["baseline", "during", "after"];
    let mut table: BTreeMap<(usize, Class), (Histogram<u64>, u64, u64)> = BTreeMap::new();
    for s in &samples {
        let e = table
            .entry((phase_of(s.start_us), s.class))
            .or_insert_with(|| (Histogram::<u64>::new_with_bounds(1, 3_600_000_000, 3).unwrap(), 0, 0));
        e.0.saturating_record(s.latency_us.max(1));
        e.1 += 1;
        if !s.ok {
            e.2 += 1;
        }
    }
    let total_errors: u64 = table.values().map(|v| v.2).sum();

    println!(
        "preload: {} keys, moving keys: {}, clients: {} per class, routers: {}, vnodes: {}, add-node duration: {} ms\n",
        args.preload,
        moving_total,
        args.clients,
        args.routers.len(),
        ring.vnodes,
        (add_end - add_start) / 1000
    );
    let offered = per_class as f64 * 1_000_000.0 / interval_us as f64;
    for class in [Class::Moving, Class::Stable] {
        let all = samples.iter().filter(|s| s.class == class).count();
        let in_window = samples.iter().filter(|s| s.class == class && s.end_us <= window_end).count();
        println!(
            "{}: {} clients, one request every {} ms each, offered rate {:.0} req/s; completed within the window: {}/{} ({:.2}%)",
            class.name(),
            per_class,
            args.interval_ms.max(1),
            offered,
            in_window,
            all,
            if all == 0 { 100.0 } else { in_window as f64 * 100.0 / all as f64 }
        );
    }
    println!();
    println!("| phase | class | ops | errors | p50 ms | p99 ms | max ms |");
    println!("|-------|-------|----:|-------:|-------:|-------:|-------:|");
    for ((p, class), (h, count, errors)) in &table {
        println!(
            "| {} | {} | {} | {} | {} | {} | {} |",
            phase_names[*p],
            class.name(),
            count,
            errors,
            ms(h.value_at_quantile(0.5)),
            ms(h.value_at_quantile(0.99)),
            ms(h.max())
        );
    }

    if let Some(path) = &args.csv {
        let mut f = std::io::BufWriter::new(std::fs::File::create(path).map_err(|e| format!("{path}: {e}"))?);
        writeln!(f, "t_ms,class,op,latency_us,ok").map_err(|e| e.to_string())?;
        for s in &samples {
            writeln!(
                f,
                "{:.3},{},{},{},{}",
                s.start_us as f64 / 1000.0,
                s.class.name(),
                if s.set { "SET" } else { "GET" },
                s.latency_us,
                if s.ok { 1 } else { 0 }
            )
            .map_err(|e| e.to_string())?;
        }
        f.flush().map_err(|e| e.to_string())?;
    }
    if let Some(path) = &args.window_csv {
        std::fs::write(
            path,
            format!("add_start_ms,add_end_ms\n{:.3},{:.3}\n", add_start as f64 / 1000.0, add_end as f64 / 1000.0),
        )
        .map_err(|e| format!("{path}: {e}"))?;
    }
    Ok(add_ok && total_errors == 0)
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    match run(args).await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => {
            eprintln!("errors occurred");
            ExitCode::from(1)
        }
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::from(2)
        }
    }
}
