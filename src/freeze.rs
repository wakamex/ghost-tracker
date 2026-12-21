//! Frozen days: once a UTC day is fully covered, its segments are rewritten as one file of transactions and one file
//! per event type sorted by ship, where each event points to its transaction by row number instead of repeating the
//! hash. Column types match what the first, Python implementation wrote, so readers see the same files.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use anyhow::{bail, Result};
use arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use chrono::{NaiveDate, TimeZone, Utc};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::schema::types::ColumnPath;
use rusqlite::{params, Connection};
use serde_json::Value;

use crate::config::package_name;
use crate::fetch::Tx;
use crate::pyjson;
use crate::store::{read_segment, tx_batch};

pub const DAY_MS: i64 = 86_400_000;

/// One flattened event value.
#[derive(Clone, Debug, PartialEq)]
enum Cell {
    Null,
    Int(i64),
    Bool(bool),
    Str(String),
    Float(f64),
}

impl Cell {
    /// The text Python's `json.dumps` gives a value turned into a string column.
    fn text(&self) -> Option<String> {
        match self {
            Cell::Null => None,
            Cell::Int(i) => Some(i.to_string()),
            Cell::Bool(b) => Some(if *b { "true" } else { "false" }.into()),
            Cell::Str(s) => Some(s.clone()),
            Cell::Float(f) => Some(pyjson::float(*f)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Int,
    Bool,
    Str,
}

/// A string of ASCII digits that reads back as the same integer and fits comfortably in 64 bits becomes an integer;
/// a list becomes its JSON text.
fn scalar(value: &Value) -> Cell {
    match value {
        Value::Null => Cell::Null,
        Value::Bool(b) => Cell::Bool(*b),
        Value::Number(n) => match n.as_i64() {
            Some(i) => Cell::Int(i),
            None => Cell::Float(n.as_f64().unwrap_or(f64::NAN)),
        },
        Value::String(s) => {
            let digits = !s.is_empty() && s.len() < 19 && s.bytes().all(|b| b.is_ascii_digit());
            match s.parse::<i64>() {
                Ok(i) if digits && i.to_string() == *s => Cell::Int(i),
                _ => Cell::Str(s.clone()),
            }
        }
        Value::Array(_) => Cell::Str(pyjson::dumps(value)),
        Value::Object(_) => unreachable!("objects are flattened"),
    }
}

fn flatten(payload: &serde_json::Map<String, Value>, prefix: &str, out: &mut Vec<(String, Cell)>) {
    for (key, value) in payload {
        match value {
            Value::Object(inner) => flatten(inner, &format!("{prefix}{key}."), out),
            _ => out.push((format!("{prefix}{key}"), scalar(value))),
        }
    }
}

/// "power.grid_fuel.FuelAdded" from "0x83d8...::grid_fuel::FuelAdded".
pub fn type_name(type_repr: &str) -> String {
    let base = type_repr.split('<').next().unwrap_or_default();
    let (package, rest) = base.split_once("::").unwrap_or((base, ""));
    format!("{}.{}", package_name(package).unwrap_or(package), rest.replace("::", "."))
}

pub fn day_ms(day: &str) -> Result<i64> {
    let date = NaiveDate::parse_from_str(day, "%Y-%m-%d")?;
    Ok(Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0).unwrap()).timestamp_millis())
}

pub fn day_of(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms).unwrap().format("%Y-%m-%d").to_string()
}

/// Oldest unfrozen day whose checkpoints, and all before them, are stored.
pub fn next_complete_day(conn: &Connection, start: u64) -> Result<Option<String>> {
    let frozen: std::collections::HashSet<String> =
        conn.prepare("SELECT day FROM days")?.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
    let (mut first, mut covered, mut expected): (Option<i64>, i64, i64) = (None, 0, start as i64);
    let mut stmt = conn.prepare("SELECT lo, hi, first_ms, last_ms FROM segments ORDER BY lo")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let (lo, hi, first_ms, last_ms): (i64, i64, Option<i64>, Option<i64>) = (row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?);
        if lo != expected {
            break;
        }
        expected = hi + 1;
        if let (Some(f), Some(l)) = (first_ms, last_ms) {
            first.get_or_insert(f);
            covered = l;
        }
    }
    let Some(first) = first else { return Ok(None) };
    let mut day = day_of(first);
    while frozen.contains(&day) {
        day = day_of(day_ms(&day)? + DAY_MS);
    }
    Ok((covered >= day_ms(&day)? + DAY_MS).then_some(day))
}

/// An event type's rows from one segment, with its columns in first-seen order.
struct Part {
    keys: Vec<String>,
    rows: Vec<Vec<(String, Cell)>>,
}

impl Part {
    /// The type pyarrow gave this column in the segment's own table: one kind, or text when kinds mix or include a
    /// float; None when every value is null.
    fn kind(&self, key: &str) -> Option<Kind> {
        let mut kinds = std::collections::BTreeSet::new();
        let mut float = false;
        for row in &self.rows {
            match row.iter().find(|(k, _)| k == key).map(|(_, c)| c) {
                Some(Cell::Int(_)) => {
                    kinds.insert(Kind::Int);
                }
                Some(Cell::Bool(_)) => {
                    kinds.insert(Kind::Bool);
                }
                Some(Cell::Str(_)) => {
                    kinds.insert(Kind::Str);
                }
                Some(Cell::Float(_)) => float = true,
                _ => {}
            }
        }
        match (kinds.len(), float) {
            (0, false) => None,
            (1, false) => kinds.into_iter().next(),
            _ => Some(Kind::Str),
        }
    }
}

/// Every event type's rows in one table: a column keeps its type when every segment agrees, and becomes text
/// otherwise; a column that is null throughout is left out, as pyarrow's concatenation did.
fn join(parts: &[Part]) -> Result<RecordBatch> {
    let mut order: Vec<String> = Vec::new();
    let mut types: BTreeMap<String, std::collections::BTreeSet<Kind>> = BTreeMap::new();
    let mut part_kinds: Vec<BTreeMap<String, Kind>> = Vec::new();
    for part in parts {
        let mut kinds = BTreeMap::new();
        for key in &part.keys {
            if let Some(k) = part.kind(key) {
                kinds.insert(key.clone(), k);
                if !types.contains_key(key) {
                    order.push(key.clone());
                }
                types.entry(key.clone()).or_default().insert(k);
            }
        }
        part_kinds.push(kinds);
    }
    let final_kind = |key: &str| {
        let set = &types[key];
        if set.len() == 1 { *set.iter().next().unwrap() } else { Kind::Str }
    };
    let mut fields = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();
    for key in &order {
        let kind = final_kind(key);
        // Each value as its own segment's column held it, then cast to the joined type.
        let values: Vec<Cell> = parts
            .iter()
            .zip(&part_kinds)
            .flat_map(|(part, kinds)| {
                let seg_kind = kinds.get(key).copied();
                part.rows.iter().map(move |row| {
                    let cell = row.iter().find(|(k, _)| k == key).map(|(_, c)| c.clone()).unwrap_or(Cell::Null);
                    match (seg_kind, &cell) {
                        (Some(Kind::Str), c) if !matches!(c, Cell::Str(_) | Cell::Null) => Cell::Str(c.text().unwrap()),
                        _ => cell,
                    }
                })
            })
            .collect();
        let (dtype, array): (DataType, ArrayRef) = match kind {
            Kind::Int => (DataType::Int64, Arc::new(values.iter().map(|c| if let Cell::Int(i) = c { Some(*i) } else { None }).collect::<Int64Array>())),
            Kind::Bool => (DataType::Boolean, Arc::new(values.iter().map(|c| if let Cell::Bool(b) = c { Some(*b) } else { None }).collect::<BooleanArray>())),
            Kind::Str => (DataType::Utf8, Arc::new(values.iter().map(Cell::text).collect::<StringArray>())),
        };
        fields.push(Field::new(key, dtype, true));
        columns.push(array);
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// Sort ascending by the given columns, nulls last, keeping the existing order of ties, as pyarrow's sort_by does.
fn sort(batch: &RecordBatch, keys: &[&str]) -> Result<RecordBatch> {
    let cols: Vec<&ArrayRef> = keys.iter().filter_map(|k| batch.column_by_name(k)).collect();
    let cmp_at = |col: &ArrayRef, a: usize, b: usize| -> Ordering {
        match (col.is_null(a), col.is_null(b)) {
            (true, true) => return Ordering::Equal,
            (true, false) => return Ordering::Greater,
            (false, true) => return Ordering::Less,
            _ => {}
        }
        if let Some(c) = col.as_any().downcast_ref::<Int64Array>() {
            c.value(a).cmp(&c.value(b))
        } else if let Some(c) = col.as_any().downcast_ref::<StringArray>() {
            c.value(a).as_bytes().cmp(c.value(b).as_bytes())
        } else if let Some(c) = col.as_any().downcast_ref::<BooleanArray>() {
            c.value(a).cmp(&c.value(b))
        } else {
            Ordering::Equal
        }
    };
    let mut idx: Vec<u32> = (0..batch.num_rows() as u32).collect();
    idx.sort_by(|&a, &b| cols.iter().map(|c| cmp_at(c, a as usize, b as usize)).find(|o| o.is_ne()).unwrap_or(Ordering::Equal));
    Ok(arrow::compute::take_record_batch(batch, &arrow::array::UInt32Array::from(idx))?)
}

/// zstd level 12; dictionaries for every column except those given, which are delta-encoded instead.
fn write(batch: &RecordBatch, path: &Path, delta: &[&str]) -> Result<()> {
    let mut props = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(12)?)).set_dictionary_enabled(true);
    for col in delta.iter().filter(|c| batch.schema().column_with_name(c).is_some()) {
        let path = ColumnPath::from(*col);
        props = props.set_column_dictionary_enabled(path.clone(), false).set_column_encoding(path, Encoding::DELTA_BINARY_PACKED);
    }
    let mut writer = ArrowWriter::try_new(File::create(path)?, batch.schema(), Some(props.build()))?;
    writer.write(batch)?;
    writer.close()?;
    Ok(())
}

fn num_rows(path: &Path) -> Result<i64> {
    Ok(SerializedFileReader::new(File::open(path)?)?.metadata().file_metadata().num_rows())
}

/// Rewrite a complete day by event type, check the counts, then drop segments that hold nothing newer.
pub fn freeze_day(conn: &Connection, root: &Path, day: &str, ping: &dyn Fn()) -> Result<(i64, i64, i64)> {
    let (tmp, out) = (root.join("days").join(format!("{day}.tmp")), root.join("days").join(day));
    for stale in [&tmp, &out] {
        let _ = std::fs::remove_dir_all(stale); // left by an interrupted freeze; its segments are still here
    }
    let (n_tx, n_events, segments) = write_day(conn, root, day, &tmp, ping)?;
    std::fs::rename(&tmp, &out)?;
    let size: i64 = std::fs::read_dir(&out)?.map(|e| e.and_then(|e| e.metadata()).map(|m| m.len() as i64)).sum::<Result<_, _>>()?;
    conn.execute("INSERT INTO days VALUES (?, ?, ?, ?)", params![day, n_tx, n_events, size])?;
    let end = day_ms(day)? + DAY_MS;
    for (lo, last_ms) in segments {
        if last_ms < end {
            let _ = std::fs::remove_file(root.join("segments").join(format!("{lo}.parquet")));
        }
    }
    Ok((n_tx, n_events, size))
}

/// Write a day's files, as far as the stored segments go, into `dir` without touching the index or the segments:
/// today's data so far, for publishing before the day is frozen.
pub fn export_day(conn: &Connection, root: &Path, day: &str, dir: &Path) -> Result<(i64, i64)> {
    let _ = std::fs::remove_dir_all(dir);
    let (n_tx, n_events, _) = write_day(conn, root, day, dir, &|| {})?;
    Ok((n_tx, n_events))
}

/// Transactions, events, and the (lo, last_ms) of each segment read.
type Written = (i64, i64, Vec<(i64, i64)>);

/// The day's transactions and events from every segment that overlaps it, written into `dir` as one file of
/// transactions and one per event type, with the counts checked. Returns the counts and the segments read.
fn write_day(conn: &Connection, root: &Path, day: &str, dir: &Path, ping: &dyn Fn()) -> Result<Written> {
    let (start, end) = (day_ms(day)?, day_ms(day)? + DAY_MS);
    let segments: Vec<(i64, i64)> = conn
        .prepare("SELECT lo, last_ms FROM segments WHERE first_ms < ? AND last_ms >= ? ORDER BY lo")?
        .query_map(params![end, start], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut transactions: Vec<Tx> = Vec::new();
    let mut events: BTreeMap<String, Vec<Part>> = BTreeMap::new();
    let (mut n_tx, mut n_events) = (0i64, 0i64);
    for (lo, _) in &segments {
        ping();
        let rows: Vec<Tx> =
            read_segment(&root.join("segments").join(format!("{lo}.parquet")))?.into_iter().filter(|r| start <= r.ts_ms && r.ts_ms < end).collect();
        let mut by_type: Vec<(String, Part)> = Vec::new(); // first-seen order within the segment
        for r in &rows {
            let list: Value = serde_json::from_str(&r.events)?;
            for (seq, e) in list.as_array().into_iter().flatten().enumerate() {
                let type_repr = e[0].as_str().unwrap_or_default();
                let mut row = vec![("tx".to_string(), Cell::Int(n_tx)), ("seq".to_string(), Cell::Int(seq as i64))];
                match &e[1] {
                    Value::Object(map) => flatten(map, "", &mut row),
                    other => row.push(("value".to_string(), scalar(other))),
                }
                if let Some((_, args)) = type_repr.split_once('<') {
                    row.push(("type_args".to_string(), Cell::Str(args[..args.len() - 1].to_string())));
                }
                let name = type_name(type_repr);
                let i = match by_type.iter().position(|(n, _)| *n == name) {
                    Some(i) => i,
                    None => {
                        by_type.push((name, Part { keys: Vec::new(), rows: Vec::new() }));
                        by_type.len() - 1
                    }
                };
                let part = &mut by_type[i].1;
                for (k, _) in &row {
                    if !part.keys.contains(k) {
                        part.keys.push(k.clone());
                    }
                }
                part.rows.push(row);
                n_events += 1;
            }
            n_tx += 1;
        }
        transactions.extend(rows);
        for (name, part) in by_type {
            events.entry(name).or_default().push(part);
        }
    }

    let tmp = dir;
    std::fs::create_dir_all(tmp)?;
    write(&tx_batch(&transactions, false)?, &tmp.join("transactions.parquet"), &["checkpoint", "ts_ms"])?;
    let mut written = 0;
    for (name, parts) in events {
        ping();
        let table = join(&parts)?;
        let keys: Vec<&str> = ["entity_id", "module_id", "tx", "seq"].into_iter().filter(|c| table.column_by_name(c).is_some()).collect();
        let path = tmp.join(format!("{name}.parquet"));
        write(&sort(&table, &keys)?, &path, &["tx", "seq"])?;
        written += num_rows(&path)?;
    }
    if written != n_events || num_rows(&tmp.join("transactions.parquet"))? != n_tx {
        bail!("frozen day {day} holds {written} events, expected {n_events}");
    }
    Ok((n_tx, n_events, segments))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn scalars_follow_python() {
        assert_eq!(scalar(&json!("123")), Cell::Int(123));
        assert_eq!(scalar(&json!("0123")), Cell::Str("0123".into()));
        assert_eq!(scalar(&json!("1234567890123456789")), Cell::Str("1234567890123456789".into()));
        assert_eq!(scalar(&json!(["a", 1])), Cell::Str(r#"["a",1]"#.into()));
        assert_eq!(type_name("0x83d87ac49045b7a439fb03ea9453bbfa75b783a733a13ae90145fed943e2c72f::grid_fuel::FuelAdded"), "power.grid_fuel.FuelAdded");
    }
}

#[cfg(test)]
mod fixture {
    //! Freezing must reproduce what the first, Python implementation wrote for the same segments
    //! (tests/fixtures/freeze.json, recorded from it), down to column types and values.
    use super::*;
    use crate::store::{open_index, store_segment};
    use arrow::array::Array;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    fn cell_json(col: &ArrayRef, i: usize) -> Value {
        if col.is_null(i) {
            return Value::Null;
        }
        if let Some(c) = col.as_any().downcast_ref::<Int64Array>() {
            Value::from(c.value(i))
        } else if let Some(c) = col.as_any().downcast_ref::<BooleanArray>() {
            Value::from(c.value(i))
        } else {
            Value::from(col.as_any().downcast_ref::<StringArray>().unwrap().value(i))
        }
    }

    fn py_type(t: &DataType) -> &'static str {
        match t {
            DataType::Int64 => "int64",
            DataType::Boolean => "bool",
            DataType::Utf8 => "string",
            _ => "other",
        }
    }

    #[test]
    fn freeze_matches_python() {
        let fixture: Value = serde_json::from_str(include_str!("../tests/fixtures/freeze.json")).unwrap();
        let root = std::env::temp_dir().join(format!("ghost-tracker-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let mut conn = open_index(&root).unwrap();
        for seg in fixture["segments"].as_array().unwrap() {
            let rows: Vec<Tx> = seg["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| Tx {
                    checkpoint: r["checkpoint"].as_i64().unwrap(),
                    ts_ms: r["ts_ms"].as_i64().unwrap(),
                    digest: r["digest"].as_str().unwrap().into(),
                    sender: r["sender"].as_str().unwrap().into(),
                    status: r["status"].as_str().unwrap().into(),
                    calls: r["calls"].as_str().unwrap().into(),
                    detail: r["detail"].as_str().map(String::from),
                    events: r["events"].as_str().unwrap().into(),
                })
                .collect();
            store_segment(&mut conn, &root, seg["lo"].as_u64().unwrap(), seg["hi"].as_u64().unwrap(), &rows).unwrap();
        }
        let activity: Vec<Value> = conn
            .prepare("select a.address, x.minute, k.name, x.n from activity x join actors a on a.id = x.actor join kinds k on k.id = x.kind order by 1, 2, 3")
            .unwrap()
            .query_map([], |r| Ok(serde_json::json!([r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?, r.get::<_, i64>(3)?])))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(Value::Array(activity), fixture["activity"]);
        let day = fixture["day"].as_str().unwrap();
        freeze_day(&conn, &root, day, &|| {}).unwrap();
        let expected = fixture["files"].as_object().unwrap();
        let mut names: Vec<String> =
            std::fs::read_dir(root.join("days").join(day)).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        names.sort();
        assert_eq!(names, expected.keys().cloned().collect::<Vec<_>>());
        for name in names {
            let file = File::open(root.join("days").join(day).join(&name)).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap().build().unwrap();
            let mut columns = Vec::new();
            let mut rows = Vec::new();
            for batch in reader {
                let batch = batch.unwrap();
                columns = batch.schema().fields().iter().map(|f| serde_json::json!([f.name(), py_type(f.data_type())])).collect();
                for i in 0..batch.num_rows() {
                    let mut row = serde_json::Map::new();
                    for (f, col) in batch.schema().fields().iter().zip(batch.columns()) {
                        row.insert(f.name().clone(), cell_json(col, i));
                    }
                    rows.push(Value::Object(row));
                }
            }
            assert_eq!(Value::Array(columns), expected[&name]["columns"], "{name} columns");
            assert_eq!(Value::Array(rows), expected[&name]["rows"], "{name} rows");
        }
        let _ = std::fs::remove_dir_all(&root);
    }
}
