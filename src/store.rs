//! Recent transactions in small segment files, and an SQLite index of segments, frozen days and per-minute activity.
//!
//! The activity index records the minutes in which each ship or wallet did something, by kind, so activity questions
//! do not read the files.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use rusqlite::{params, Connection};
use serde_json::Value;

use crate::config::SERVER;
use crate::fetch::Tx;

const INDEX_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS segments (
    lo INTEGER PRIMARY KEY, hi INTEGER NOT NULL, txs INTEGER NOT NULL, events INTEGER NOT NULL,
    first_ms INTEGER, last_ms INTEGER
);
CREATE TABLE IF NOT EXISTS days (day TEXT PRIMARY KEY, txs INTEGER NOT NULL, events INTEGER NOT NULL, bytes INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS actors (id INTEGER PRIMARY KEY, address TEXT UNIQUE NOT NULL);
CREATE TABLE IF NOT EXISTS kinds (id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);
CREATE TABLE IF NOT EXISTS activity (
    actor INTEGER NOT NULL, minute INTEGER NOT NULL, kind INTEGER NOT NULL, n INTEGER NOT NULL,
    PRIMARY KEY (actor, minute, kind)
) WITHOUT ROWID;
";

pub fn open_index(root: &Path) -> Result<Connection> {
    std::fs::create_dir_all(root)?;
    let conn = Connection::open(root.join("index.sqlite"))?;
    conn.busy_timeout(std::time::Duration::from_secs(30))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.execute_batch(INDEX_SCHEMA)?;
    Ok(conn)
}

pub fn segment_schema(with_events: bool) -> Arc<Schema> {
    let mut fields = vec![
        Field::new("checkpoint", DataType::Int64, true),
        Field::new("ts_ms", DataType::Int64, true),
        Field::new("digest", DataType::Utf8, true),
        Field::new("sender", DataType::Utf8, true),
        Field::new("status", DataType::Utf8, true),
        Field::new("calls", DataType::Utf8, true),
        Field::new("detail", DataType::Utf8, true),
    ];
    if with_events {
        fields.push(Field::new("events", DataType::Utf8, true));
    }
    Arc::new(Schema::new(fields))
}

/// Rows as an Arrow batch: the segment columns, with or without the events.
pub fn tx_batch(rows: &[Tx], with_events: bool) -> Result<RecordBatch> {
    let text = |f: fn(&Tx) -> Option<&str>| -> ArrayRef { Arc::new(rows.iter().map(f).collect::<StringArray>()) };
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|r| Some(r.checkpoint)).collect::<Int64Array>()),
        Arc::new(rows.iter().map(|r| Some(r.ts_ms)).collect::<Int64Array>()),
        text(|r| Some(&r.digest)),
        text(|r| Some(&r.sender)),
        text(|r| Some(&r.status)),
        text(|r| Some(&r.calls)),
        text(|r| r.detail.as_deref()),
    ];
    if with_events {
        columns.push(text(|r| Some(&r.events)));
    }
    Ok(RecordBatch::try_new(segment_schema(with_events), columns)?)
}

pub fn read_segment(path: &Path) -> Result<Vec<Tx>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch?;
        let int = |name: &str| batch.column_by_name(name).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone();
        let text = |name: &str| batch.column_by_name(name).unwrap().as_any().downcast_ref::<StringArray>().unwrap().clone();
        let (cp, ts, dg, se, st, ca, de, ev) =
            (int("checkpoint"), int("ts_ms"), text("digest"), text("sender"), text("status"), text("calls"), text("detail"), text("events"));
        for i in 0..batch.num_rows() {
            out.push(Tx {
                checkpoint: cp.value(i),
                ts_ms: ts.value(i),
                digest: dg.value(i).to_string(),
                sender: se.value(i).to_string(),
                status: st.value(i).to_string(),
                calls: ca.value(i).to_string(),
                detail: (!de.is_null(i)).then(|| de.value(i).to_string()),
                events: ev.value(i).to_string(),
            });
        }
    }
    Ok(out)
}

/// Event name without its package. Elastic power requests come from recharging capacitors, so they are told apart.
pub fn event_kind(type_repr: &str, payload: &Value) -> String {
    let base = type_repr.split('<').next().unwrap_or_default();
    let name = base.split_once("::").map(|(_, n)| n).unwrap_or(base);
    match payload.get("draw_kind").and_then(|d| d.get("@variant")).and_then(Value::as_str) {
        Some(variant) if !variant.is_empty() => format!("{name}:{variant}"),
        _ => name.to_string(),
    }
}

/// How many times each ship or wallet did each kind of thing in each minute.
pub fn activity_counts(rows: &[Tx]) -> Result<BTreeMap<(String, i64, String), i64>> {
    let mut counts = BTreeMap::new();
    for r in rows {
        let minute = r.ts_ms.div_euclid(60_000);
        if r.sender != SERVER {
            *counts.entry((r.sender.to_lowercase(), minute, "signed".to_string())).or_insert(0) += 1;
        }
        let events: Value = serde_json::from_str(&r.events)?;
        for e in events.as_array().into_iter().flatten() {
            let (type_repr, payload) = (e[0].as_str().unwrap_or_default(), &e[1]);
            if let Some(entity) = payload.get("entity_id").and_then(Value::as_str) {
                *counts.entry((entity.to_lowercase(), minute, event_kind(type_repr, payload))).or_insert(0) += 1;
            }
        }
    }
    Ok(counts)
}

pub fn event_count(rows: &[Tx]) -> Result<i64> {
    let mut n = 0;
    for r in rows {
        n += serde_json::from_str::<Value>(&r.events)?.as_array().map_or(0, Vec::len) as i64;
    }
    Ok(n)
}

/// Write the file first, then record it with its activity in one transaction, so a crash only repeats the window.
pub fn store_segment(conn: &mut Connection, root: &Path, lo: u64, hi: u64, rows: &[Tx]) -> Result<()> {
    if !rows.is_empty() {
        let dir = root.join("segments");
        std::fs::create_dir_all(&dir)?;
        let (path, tmp) = (dir.join(format!("{lo}.parquet")), dir.join(format!("{lo}.tmp")));
        let props = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(9)?)).build();
        let mut writer = ArrowWriter::try_new(File::create(&tmp)?, segment_schema(true), Some(props))?;
        writer.write(&tx_batch(rows, true)?)?;
        writer.close()?;
        std::fs::rename(&tmp, &path)?;
    }
    let counts = activity_counts(rows)?;
    let (first, last) = (rows.iter().map(|r| r.ts_ms).min(), rows.iter().map(|r| r.ts_ms).max());
    let tx = conn.transaction()?;
    tx.execute(
        "INSERT INTO segments VALUES (?, ?, ?, ?, ?, ?)",
        params![lo as i64, hi as i64, rows.len() as i64, event_count(rows)?, first, last],
    )?;
    for actor in counts.keys().map(|(a, _, _)| a).collect::<BTreeSet<_>>() {
        tx.execute("INSERT OR IGNORE INTO actors (address) VALUES (?)", [actor])?;
    }
    for kind in counts.keys().map(|(_, _, k)| k).collect::<BTreeSet<_>>() {
        tx.execute("INSERT OR IGNORE INTO kinds (name) VALUES (?)", [kind])?;
    }
    {
        let mut upsert = tx.prepare(
            "INSERT INTO activity SELECT a.id, ?, k.id, ? FROM actors a, kinds k WHERE a.address = ? AND k.name = ?
             ON CONFLICT (actor, minute, kind) DO UPDATE SET n = n + excluded.n",
        )?;
        for ((actor, minute, kind), n) in &counts {
            upsert.execute(params![minute, n, actor, kind])?;
        }
    }
    tx.commit()?;
    Ok(())
}

/// Oldest stretch of checkpoints between stored segments that is still missing.
pub fn next_gap(conn: &Connection, start: u64) -> Result<Option<(u64, u64)>> {
    let mut expected = start as i64;
    let mut stmt = conn.prepare("SELECT lo, hi FROM segments ORDER BY lo")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let (lo, hi): (i64, i64) = (row.get(0)?, row.get(1)?);
        if lo > expected {
            return Ok(Some((expected as u64, (lo - 1) as u64)));
        }
        expected = hi + 1;
    }
    Ok(None)
}
