//! Start a capture from a published mirror instead of backfilling from the chain.
//!
//! A mirror (such as https://data.waka.mx) publishes `manifest.json`, the frozen days and a snapshot of
//! `index.sqlite`. The snapshot also records recent segments whose files are not published, so after downloading,
//! the index keeps only what the downloaded days cover: segment rows that end before the midnight after the last
//! downloaded day, and activity before the first row it drops. `capture` then backfills the rest from the chain,
//! counting the dropped minutes' activity again exactly once.

use std::path::Path;

use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::freeze::{day_ms, DAY_MS};

const MAX_BYTES: u64 = 1 << 30;

fn get(agent: &ureq::Agent, url: &str) -> Result<Vec<u8>> {
    let mut resp = agent.get(url).call().with_context(|| format!("GET {url}"))?;
    if resp.status().as_u16() != 200 {
        bail!("GET {url}: HTTP {}", resp.status());
    }
    Ok(resp.body_mut().with_config().limit(MAX_BYTES).read_to_vec()?)
}

/// Download `path` from the mirror into `dest`, refusing it unless its SHA-256 matches the manifest.
fn fetch_checked(agent: &ureq::Agent, base: &str, file: &Value, dest: &Path) -> Result<u64> {
    let path = file["path"].as_str().context("manifest entry without a path")?;
    let bytes = get(agent, &format!("{base}/{path}"))?;
    let sha: String = Sha256::digest(&bytes).iter().map(|b| format!("{b:02x}")).collect();
    if Some(sha.as_str()) != file["sha256"].as_str() {
        bail!("{path}: checksum {sha} does not match the manifest");
    }
    std::fs::write(dest, &bytes)?;
    Ok(bytes.len() as u64)
}

pub fn seed(root: &Path, base: &str) -> Result<()> {
    let base = base.trim_end_matches('/');
    if root.join("index.sqlite").exists() {
        bail!("{} already holds a capture; seed starts only an empty one", root.display());
    }
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .user_agent(concat!("ghost-tracker/", env!("CARGO_PKG_VERSION")))
        .build()
        .into();
    let manifest: Value = serde_json::from_slice(&get(&agent, &format!("{base}/manifest.json"))?)?;
    let days = manifest["days"].as_array().context("manifest without days")?;
    std::fs::create_dir_all(root.join("days"))?;

    let mut total = 0u64;
    let mut downloaded: Vec<&str> = Vec::new();
    for day in days {
        let name = day["day"].as_str().context("manifest day without a date")?;
        let (tmp, out) = (root.join("days").join(format!("{name}.tmp")), root.join("days").join(name));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp)?;
        for file in day["files"].as_array().into_iter().flatten() {
            let fname = file["path"].as_str().and_then(|p| p.rsplit('/').next()).context("bad file path")?;
            total += fetch_checked(&agent, base, file, &tmp.join(fname))?;
        }
        std::fs::rename(&tmp, &out)?;
        downloaded.push(name);
        eprintln!("downloaded {name}");
    }
    let Some(last) = downloaded.last() else { bail!("the mirror lists no frozen days") };

    // Recent transactions not frozen yet, as segment files: with them the capture resumes minutes from the present.
    std::fs::create_dir_all(root.join("segments"))?;
    for file in manifest["segments"].as_array().into_iter().flatten() {
        let fname = file["path"].as_str().and_then(|p| p.rsplit('/').next()).context("bad segment path")?;
        total += fetch_checked(&agent, base, file, &root.join("segments").join(fname))?;
    }

    // The index goes in last, so an interrupted seed leaves no index and can simply be run again.
    let index_tmp = root.join("index.sqlite.tmp");
    total += fetch_checked(&agent, base, &manifest["index"], &index_tmp)?;
    let conn = Connection::open(&index_tmp)?;
    trim_index(&conn, &downloaded, &root.join("segments"))?;
    drop(conn);
    std::fs::rename(&index_tmp, root.join("index.sqlite"))?;
    eprintln!(
        "seeded {} days ({:.1} MB) from {base}; run `ghost-tracker capture` to fill in from {last} onward",
        downloaded.len(),
        total as f64 / 1e6
    );
    Ok(())
}

/// Keep only what was downloaded: the downloaded days' `days` rows, and segment rows up to the first one that holds
/// transactions after the last downloaded day but has no segment file here. From that row on, the capture fetches
/// everything again, so its activity is removed too, from the row's first transaction.
fn trim_index(conn: &Connection, downloaded: &[&str], segments: &Path) -> Result<()> {
    let last = downloaded.last().context("no days")?;
    let cut = day_ms(last)? + DAY_MS;
    let rows: Vec<(i64, i64)> = conn
        .prepare("SELECT lo, txs FROM segments WHERE last_ms >= ? ORDER BY lo")? // empty segments have no times
        .query_map([cut], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let first_dropped = rows.iter().find(|(lo, txs)| *txs > 0 && !segments.join(format!("{lo}.parquet")).exists()).map(|(lo, _)| *lo);
    let placeholders = downloaded.iter().map(|_| "?").collect::<Vec<_>>().join(",");
    conn.execute(&format!("DELETE FROM days WHERE day NOT IN ({placeholders})"), rusqlite::params_from_iter(downloaded))?;
    if let Some(lo) = first_dropped {
        let from: i64 = conn
            .query_row("SELECT MIN(first_ms) FROM segments WHERE lo >= ? AND first_ms IS NOT NULL", [lo], |r| r.get::<_, Option<i64>>(0))?
            .unwrap_or(cut);
        conn.execute("DELETE FROM segments WHERE lo >= ?", [lo])?;
        conn.execute("DELETE FROM activity WHERE minute >= ?", params![from.div_euclid(60_000)])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_keeps_what_the_days_cover() {
        let dir = std::env::temp_dir().join(format!("ghost-tracker-seed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let conn = crate::store::open_index(&dir).unwrap();
        let d19 = day_ms("2026-12-19").unwrap();
        let (h, m) = (3_600_000i64, 60_000i64);
        // a segment inside 19 Dec, an empty one, one spanning midnight into 20 Dec, then one inside 20 Dec
        for (lo, hi, first, last) in [(1, 10, Some(d19 + h), Some(d19 + 2 * h)), (11, 20, None, None), (21, 30, Some(d19 + 24 * h - 5 * m), Some(d19 + 24 * h + 5 * m)), (31, 40, Some(d19 + 25 * h), Some(d19 + 26 * h))] {
            conn.execute("INSERT INTO segments VALUES (?, ?, 1, 1, ?, ?)", params![lo, hi, first, last]).unwrap();
        }
        for day in ["2026-12-19", "2026-12-20"] {
            conn.execute("INSERT INTO days VALUES (?, 1, 1, 1)", [day]).unwrap();
        }
        conn.execute("INSERT INTO actors (address) VALUES ('0xa')", []).unwrap();
        conn.execute("INSERT INTO kinds (name) VALUES ('signed')", []).unwrap();
        for minute in [(d19 + h) / m, (d19 + 24 * h - 10 * m) / m, (d19 + 24 * h - 3 * m) / m, (d19 + 25 * h) / m] {
            conn.execute("INSERT INTO activity VALUES (1, ?, 1, 1)", [minute]).unwrap();
        }
        // The mirror froze 20 Dec in its index but only 19 Dec was downloaded.
        let segs = dir.join("segments");
        std::fs::create_dir_all(&segs).unwrap();
        trim_index(&conn, &["2026-12-19"], &segs).unwrap();
        let days: Vec<String> = conn.prepare("SELECT day FROM days").unwrap().query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
        let los: Vec<i64> = conn.prepare("SELECT lo FROM segments ORDER BY lo").unwrap().query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
        let minutes: Vec<i64> = conn.prepare("SELECT minute FROM activity ORDER BY minute").unwrap().query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
        assert_eq!(days, ["2026-12-19"]);
        assert_eq!(los, [1, 11]); // the spanning segment and everything after it are fetched again
        assert_eq!(minutes, [(d19 + h) / m, (d19 + 24 * h - 10 * m) / m]); // activity from the spanning segment's start is recounted
        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn trim_keeps_downloaded_segments() {
        let dir = std::env::temp_dir().join(format!("ghost-tracker-seed2-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let conn = crate::store::open_index(&dir).unwrap();
        let d19 = day_ms("2026-12-19").unwrap();
        let (h, m) = (3_600_000i64, 60_000i64);
        for (lo, hi, first, last) in [(1, 10, d19 + h, d19 + 2 * h), (21, 30, d19 + 24 * h - 5 * m, d19 + 24 * h + 5 * m), (31, 40, d19 + 25 * h, d19 + 26 * h), (41, 50, d19 + 27 * h, d19 + 28 * h)] {
            conn.execute("INSERT INTO segments VALUES (?, ?, 1, 1, ?, ?)", params![lo, hi, first, last]).unwrap();
        }
        conn.execute("INSERT INTO days VALUES ('2026-12-19', 1, 1, 1)", []).unwrap();
        conn.execute("INSERT INTO actors (address) VALUES ('0xa')", []).unwrap();
        conn.execute("INSERT INTO kinds (name) VALUES ('signed')", []).unwrap();
        for minute in [(d19 + 24 * h) / m, (d19 + 26 * h) / m, (d19 + 27 * h) / m] {
            conn.execute("INSERT INTO activity VALUES (1, ?, 1, 1)", [minute]).unwrap();
        }
        // Segments 21 and 31 were downloaded; 41 was written after the mirror's upload and is missing.
        let segs = dir.join("segments");
        std::fs::create_dir_all(&segs).unwrap();
        for lo in [21, 31] {
            std::fs::write(segs.join(format!("{lo}.parquet")), b"x").unwrap();
        }
        trim_index(&conn, &["2026-12-19"], &segs).unwrap();
        let los: Vec<i64> = conn.prepare("SELECT lo FROM segments ORDER BY lo").unwrap().query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
        let minutes: Vec<i64> = conn.prepare("SELECT minute FROM activity ORDER BY minute").unwrap().query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
        assert_eq!(los, [1, 21, 31]);
        assert_eq!(minutes, [(d19 + 24 * h) / m, (d19 + 26 * h) / m]);
        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
