//! Reading every game transaction in a range of checkpoints.
//!
//! Every game transaction, from the server or a player, calls the core package, so one query per core version
//! returns all of them with their calls and events.

use anyhow::{Context, Result};
use serde_json::{json, Value};

use crate::config::SERVER;
use crate::graphql::{Client, ReplicaLag};
use crate::pyjson;

const EVENTS: &str = "pageInfo{hasNextPage endCursor} nodes{contents{type{repr} json}}";
const COMMANDS: &str =
    "pageInfo{hasNextPage endCursor} nodes{__typename ... on MoveCallCommand{function{name module{name package{address}}}}}";
const DETAIL_BATCH: usize = 10;

fn transactions_query() -> String {
    format!(
        "query($f:TransactionFilter!,$a:String){{checkpoint{{sequenceNumber}} transactions(first:50,after:$a,filter:$f){{\
         pageInfo{{hasNextPage endCursor}} nodes{{digest sender{{address}} \
         effects{{status timestamp checkpoint{{sequenceNumber}} events(first:50){{{EVENTS}}}}} \
         kind{{... on ProgrammableTransaction{{commands(first:50){{{COMMANDS}}}}}}}}}}}}}"
    )
}

/// One stored transaction, the row of a segment file.
#[derive(Clone, Debug, PartialEq)]
pub struct Tx {
    pub checkpoint: i64,
    pub ts_ms: i64,
    pub digest: String,
    pub sender: String,
    pub status: String,
    /// JSON list of "package::module::function" for each Move call.
    pub calls: String,
    /// The full transaction JSON, kept for player transactions, which may emit no event.
    pub detail: Option<String>,
    /// JSON list of [type, payload] for each event.
    pub events: String,
}

/// Milliseconds since the epoch, computed as Python's `int(datetime.timestamp() * 1000)` does, float steps included,
/// so the stored values agree with files written by the earlier implementation.
pub fn iso_ms(ts: &str) -> Result<i64> {
    let dt = chrono::DateTime::parse_from_rfc3339(ts).with_context(|| format!("timestamp {ts}"))?;
    let micros = dt.timestamp() * 1_000_000 + i64::from(dt.timestamp_subsec_micros());
    Ok(((micros as f64 / 1e6) * 1000.0) as i64)
}

/// A number GraphQL may send as a JSON number or as a string.
fn int(v: &Value) -> i64 {
    v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())).unwrap_or(0)
}

fn str_at<'a>(v: &'a Value, path: &[&str]) -> &'a str {
    path.iter().fold(v, |v, k| &v[*k]).as_str().unwrap_or_default()
}

/// All nodes of a list that may continue past its first page.
fn drain(client: &mut Client, digest: &str, first: &Value, query: &str, pick: fn(&Value) -> &Value) -> Result<Vec<Value>> {
    let mut nodes: Vec<Value> = first["nodes"].as_array().cloned().unwrap_or_default();
    let mut page = first.clone();
    while page["pageInfo"]["hasNextPage"].as_bool().unwrap_or(false) {
        let data = client.query(query, Some(&json!({"d": digest, "a": page["pageInfo"]["endCursor"]})))?;
        page = pick(&data["transaction"]).clone();
        nodes.extend(page["nodes"].as_array().cloned().unwrap_or_default());
    }
    Ok(nodes)
}

/// Every game transaction in checkpoints `lo` to `hi` inclusive, in chain order.
pub fn fetch_window(client: &mut Client, core: &[String], lo: u64, hi: u64, pause: &dyn Fn()) -> Result<Vec<Tx>> {
    let more_events = format!("query($d:String!,$a:String){{transaction(digest:$d){{effects{{events(first:50,after:$a){{{EVENTS}}}}}}}}}");
    let more_commands = format!(
        "query($d:String!,$a:String){{transaction(digest:$d){{kind{{... on ProgrammableTransaction{{commands(first:50,after:$a){{{COMMANDS}}}}}}}}}}}"
    );
    let query = transactions_query();
    // Keyed by digest in first-seen order, as a Python dict is, then sorted stably by checkpoint.
    let mut order: Vec<String> = Vec::new();
    let mut rows: std::collections::HashMap<String, Tx> = std::collections::HashMap::new();
    for address in core {
        let mut cursor = Value::Null;
        loop {
            let vars = json!({"f": {"function": address, "afterCheckpoint": lo - 1, "beforeCheckpoint": hi + 1}, "a": cursor});
            let data = client.query(&query, Some(&vars))?;
            let tip = int(&data["checkpoint"]["sequenceNumber"]);
            if tip < hi as i64 {
                return Err(ReplicaLag(format!("server is behind checkpoint {hi}")).into());
            }
            let page = &data["transactions"];
            for tx in page["nodes"].as_array().cloned().unwrap_or_default() {
                let digest = tx["digest"].as_str().unwrap_or_default().to_string();
                let effects = &tx["effects"];
                let events = drain(client, &digest, &effects["events"], &more_events, |t| &t["effects"]["events"])?;
                let commands = drain(client, &digest, &tx["kind"]["commands"], &more_commands, |t| &t["kind"]["commands"])?;
                let calls: Vec<Value> = commands
                    .iter()
                    .filter_map(|c| c.get("function").filter(|f| !f.is_null()))
                    .map(|f| {
                        Value::String(format!(
                            "{}::{}::{}",
                            str_at(f, &["module", "package", "address"]),
                            str_at(f, &["module", "name"]),
                            str_at(f, &["name"])
                        ))
                    })
                    .collect();
                let events: Vec<Value> =
                    events.iter().map(|e| json!([e["contents"]["type"]["repr"], e["contents"]["json"]])).collect();
                let row = Tx {
                    checkpoint: int(&effects["checkpoint"]["sequenceNumber"]),
                    ts_ms: iso_ms(effects["timestamp"].as_str().unwrap_or_default())?,
                    digest: digest.clone(),
                    sender: str_at(&tx, &["sender", "address"]).to_string(),
                    status: effects["status"].as_str().unwrap_or_default().to_string(),
                    calls: pyjson::dumps(&Value::Array(calls)),
                    detail: None,
                    events: pyjson::dumps(&Value::Array(events)),
                };
                if rows.insert(digest.clone(), row).is_none() {
                    order.push(digest);
                }
            }
            pause();
            if !page["pageInfo"]["hasNextPage"].as_bool().unwrap_or(false) {
                break;
            }
            cursor = page["pageInfo"]["endCursor"].clone();
        }
    }
    // Docking and other player actions may emit no event, so their full inputs are kept.
    let signed: Vec<String> = order.iter().filter(|d| rows[*d].sender != SERVER).cloned().collect();
    for batch in signed.chunks(DETAIL_BATCH) {
        let fields: Vec<String> =
            batch.iter().enumerate().map(|(k, d)| format!("t{k}:transaction(digest:\"{d}\"){{transactionJson}}")).collect();
        let data = client.query(&format!("{{{}}}", fields.join(" ")), None)?;
        for (k, digest) in batch.iter().enumerate() {
            rows.get_mut(digest).unwrap().detail = Some(pyjson::dumps(&data[format!("t{k}")]["transactionJson"]));
        }
        pause();
    }
    let mut out: Vec<Tx> = order.into_iter().map(|d| rows.remove(&d).unwrap()).collect();
    out.sort_by_key(|r| r.checkpoint); // stable, as Python's sorted
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iso_ms_matches_python() {
        // Python: int(datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp() * 1000)
        assert_eq!(iso_ms("2026-12-15T10:55:29.123Z").unwrap(), 1797332129123);
        assert_eq!(iso_ms("2026-12-15T10:55:29Z").unwrap(), 1797332129000);
    }
}
