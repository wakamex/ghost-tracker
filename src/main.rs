//! Complete capture of EVE Frontier's chain traffic on Sui, stored compactly.

mod config;
mod fetch;
mod freeze;
mod graphql;
mod pyjson;
mod seed;
mod store;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use clap::{Parser, Subcommand};
use rusqlite::Connection;
use serde_json::{json, Value};

use graphql::{Client, ReplicaLag};

/// Checkpoints per segment: about five minutes.
const SEGMENT_CHECKPOINTS: u64 = 1200;
const LIVE_EVERY: Duration = Duration::from_secs(60);
/// Stay this many checkpoints behind the tip, so every replica has them.
const TIP_LAG: u64 = 40;
const BACKFILL_PAUSE: Duration = Duration::from_secs(1);
const MAX_FAILURES: u32 = 10;

#[derive(Parser)]
#[command(version, about = "Capture every transaction of EVE Frontier's Stillness server on Sui, and freeze each finished day into compact Parquet files.")]
struct Cli {
    /// Where the segments, frozen days and index live.
    #[arg(long, global = true, default_value_os_t = default_root())]
    root: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Follow the chain, backfilling from the start checkpoint, until stopped.
    Capture {
        /// Sui GraphQL endpoints, tried in order.
        #[arg(long = "endpoint", default_value = config::DEFAULT_ENDPOINT)]
        endpoints: Vec<String>,
        /// First checkpoint to keep.
        #[arg(long, default_value_t = config::CYCLE8_START)]
        start: u64,
    },
    /// Fetch and store one window of checkpoints as a segment, as the capture would.
    Fetch {
        lo: u64,
        hi: u64,
        #[arg(long = "endpoint", default_value = config::DEFAULT_ENDPOINT)]
        endpoints: Vec<String>,
    },
    /// Write a day's files (YYYY-MM-DD), as far as the stored segments go, into a folder without changing the
    /// capture: today's data so far, for publishing before the day is frozen.
    ExportDay {
        day: String,
        #[arg(long)]
        out: PathBuf,
    },
    /// Freeze one UTC day (YYYY-MM-DD) from the stored segments, whether or not it is complete.
    FreezeDay { day: String },
    /// Start an empty data folder from a published mirror's frozen days and index, then run `capture` to fill in
    /// the rest from the chain.
    Seed {
        /// The mirror's base URL; it serves manifest.json, index.sqlite and days/.
        #[arg(long, default_value = "https://data.waka.mx")]
        from: String,
    },
    /// Print coverage, size and frozen days as JSON.
    Status {
        #[arg(long, default_value_t = config::CYCLE8_START)]
        start: u64,
    },
}

fn default_root() -> PathBuf {
    let data = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(std::env::var_os("HOME").unwrap_or_default()).join(".local/share"));
    data.join("ghost-tracker")
}

/// Tell systemd how we are, when it started us with a notify socket.
fn sd_notify(state: &str) {
    let Some(path) = std::env::var_os("NOTIFY_SOCKET") else { return };
    let Ok(sock) = std::os::unix::net::UnixDatagram::unbound() else { return };
    let bytes = path.as_encoded_bytes();
    if let Some(name) = bytes.strip_prefix(b"@") {
        use std::os::linux::net::SocketAddrExt;
        if let Ok(addr) = std::os::unix::net::SocketAddr::from_abstract_name(name) {
            let _ = sock.send_to_addr(state.as_bytes(), &addr);
        }
    } else {
        let _ = sock.send_to(state.as_bytes(), Path::new(&path));
    }
}

/// Tip, less the lag, and every version of the core package, read together so a new version is never noticed late.
fn head(client: &mut Client) -> Result<(u64, Vec<String>)> {
    let data = client.query(
        &format!("{{checkpoint{{sequenceNumber}} packageVersions(address:\"{}\",first:50){{nodes{{address}}}}}}", config::core_package()),
        None,
    )?;
    let tip = data["checkpoint"]["sequenceNumber"].as_u64().or_else(|| data["checkpoint"]["sequenceNumber"].as_str()?.parse().ok()).unwrap_or(0);
    let core = data["packageVersions"]["nodes"].as_array().into_iter().flatten().filter_map(|n| n["address"].as_str().map(String::from)).collect();
    Ok((tip.saturating_sub(TIP_LAG), core))
}

fn capture(root: &Path, endpoints: Vec<String>, start: u64) -> Result<()> {
    let stop = Arc::new(AtomicBool::new(false));
    for sig in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
        signal_hook::flag::register(sig, Arc::clone(&stop))?;
    }
    let ping = || sd_notify("WATCHDOG=1");
    let mut conn = store::open_index(root)?;
    let mut client = Client::new(endpoints)?;
    client.on_wait = Box::new(ping);
    client.verify_chain(config::CHAIN_ID)?;
    sd_notify("READY=1");
    let mut core: Vec<String> = Vec::new();
    let (mut failures, mut next_live) = (0u32, Instant::now());
    while !stop.load(Ordering::Relaxed) {
        ping();
        let result: Result<()> = (|| {
            if Instant::now() >= next_live {
                next_live = Instant::now() + LIVE_EVERY;
                let (tip, versions) = head(&mut client)?;
                core = versions;
                let stored: Option<i64> = conn.query_row("SELECT MAX(hi) FROM segments", [], |r| r.get(0))?;
                // After an outage only the newest part is read here; the rest becomes a gap for the backfill.
                let lo = (stored.unwrap_or(0) as u64 + 1).max(tip.saturating_sub(SEGMENT_CHECKPOINTS) + 1).max(start);
                if lo <= tip {
                    let rows = fetch::fetch_window(&mut client, &core, lo, tip, &|| {})?;
                    store::store_segment(&mut conn, root, lo, tip, &rows)?;
                }
                if let Some(day) = freeze::next_complete_day(&conn, start)? {
                    let (txs, events, bytes) = freeze::freeze_day(&conn, root, &day, &ping)?;
                    eprintln!("froze {day}: {txs} transactions, {events} events, {bytes} bytes");
                }
            } else if let Some((lo, gap_hi)) = store::next_gap(&conn, start)? {
                let hi = gap_hi.min(lo + SEGMENT_CHECKPOINTS - 1);
                let rows = fetch::fetch_window(&mut client, &core, lo, hi, &|| std::thread::sleep(BACKFILL_PAUSE))?;
                store::store_segment(&mut conn, root, lo, hi, &rows)?;
            } else {
                std::thread::sleep(Duration::from_secs(2));
            }
            Ok(())
        })();
        match result {
            Ok(()) => failures = 0,
            Err(e) => {
                failures += 1;
                let lag = e.downcast_ref::<ReplicaLag>().is_some();
                eprintln!("read failed ({failures} in a row{}): {}", if lag { ", replica behind" } else { "" }, format!("{e:#}").chars().take(300).collect::<String>());
                if failures >= MAX_FAILURES {
                    return Err(e);
                }
                std::thread::sleep(Duration::from_secs(u64::from(5 * failures).min(60)));
            }
        }
    }
    Ok(())
}

fn status(root: &Path, start: u64) -> Result<Value> {
    let conn = Connection::open_with_flags(root.join("index.sqlite"), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    type Totals = (Option<i64>, Option<i64>, Option<i64>, Option<i64>, Option<i64>);
    let (newest, stored, txs, events, last_ms): Totals = conn.query_row(
        "SELECT MAX(hi), SUM(hi - lo + 1), SUM(txs), SUM(events), MAX(last_ms) FROM segments",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )?;
    let days: Vec<Value> = conn
        .prepare("SELECT day, txs, events, bytes FROM days ORDER BY day")?
        .query_map([], |r| {
            Ok(json!({"day": r.get::<_, String>(0)?, "transactions": r.get::<_, i64>(1)?, "events": r.get::<_, i64>(2)?, "bytes": r.get::<_, i64>(3)?}))
        })?
        .collect::<Result<_, _>>()?;
    let gap = store::next_gap(&conn, start)?;
    let span = (newest.unwrap_or(start as i64) - start as i64 + 1).max(1);
    let now_s = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64();
    Ok(json!({
        "covered_percent": (1000.0 * stored.unwrap_or(0) as f64 / span as f64).round() / 10.0,
        "backfilling_from": gap.map(|g| g.0),
        "seconds_behind": last_ms.map(|ms| (now_s - ms as f64 / 1000.0).round() as i64),
        "transactions": txs.unwrap_or(0),
        "events": events.unwrap_or(0),
        "frozen_days": days,
        "index_bytes": std::fs::metadata(root.join("index.sqlite"))?.len(),
    }))
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Capture { endpoints, start } => capture(&cli.root, endpoints, start),
        Command::Fetch { lo, hi, endpoints } => {
            let mut conn = store::open_index(&cli.root)?;
            let mut client = Client::new(endpoints)?;
            client.verify_chain(config::CHAIN_ID)?;
            let (_, core) = head(&mut client)?;
            let rows = fetch::fetch_window(&mut client, &core, lo, hi, &|| {})?;
            store::store_segment(&mut conn, &cli.root, lo, hi, &rows)?;
            println!("stored {} transactions for checkpoints {lo} to {hi}", rows.len());
            Ok(())
        }
        Command::ExportDay { day, out } => {
            let conn = Connection::open_with_flags(cli.root.join("index.sqlite"), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            let (txs, events) = freeze::export_day(&conn, &cli.root, &day, &out)?;
            println!("exported {day}: {txs} transactions, {events} events");
            Ok(())
        }
        Command::FreezeDay { day } => {
            let conn = store::open_index(&cli.root)?;
            let (txs, events, bytes) = freeze::freeze_day(&conn, &cli.root, &day, &|| {})?;
            println!("froze {day}: {txs} transactions, {events} events, {bytes} bytes");
            Ok(())
        }
        Command::Seed { from } => seed::seed(&cli.root, &from),
        Command::Status { start } => {
            println!("{}", serde_json::to_string_pretty(&status(&cli.root, start)?)?);
            Ok(())
        }
    }
}
