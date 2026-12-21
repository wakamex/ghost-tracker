//! A Sui GraphQL client: retries on rate limits and server errors, and fails over across endpoints in order.

use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Result};
use serde_json::{json, Value};

const TIMEOUT: Duration = Duration::from_secs(25);
const MAX_RETRIES: u32 = 4;

pub struct Client {
    endpoints: Vec<String>,
    active: usize,
    agent: ureq::Agent,
    /// Called while waiting, so a systemd watchdog keeps hearing from us.
    pub on_wait: Box<dyn Fn()>,
}

/// The server answered with data from before the window we asked about; retry later.
#[derive(Debug)]
pub struct ReplicaLag(pub String);

impl std::fmt::Display for ReplicaLag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ReplicaLag {}

impl Client {
    pub fn new(endpoints: Vec<String>) -> Result<Self> {
        if endpoints.is_empty() {
            bail!("at least one GraphQL endpoint is required");
        }
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(TIMEOUT))
            .http_status_as_error(false)
            .user_agent(concat!("ghost-tracker/", env!("CARGO_PKG_VERSION")))
            .build()
            .new_agent();
        Ok(Self { endpoints, active: 0, agent, on_wait: Box::new(|| {}) })
    }

    fn sleep(&self, seconds: f64) {
        let end = Instant::now() + Duration::from_secs_f64(seconds);
        loop {
            (self.on_wait)();
            let now = Instant::now();
            if now >= end {
                return;
            }
            std::thread::sleep((end - now).min(Duration::from_secs(5)));
        }
    }

    fn query_endpoint(&self, endpoint: &str, query: &str, variables: Option<&Value>) -> Result<Value> {
        let mut payload = json!({ "query": query });
        if let Some(v) = variables {
            payload["variables"] = v.clone();
        }
        let mut last = String::new();
        for attempt in 0..MAX_RETRIES {
            let more = attempt + 1 < MAX_RETRIES;
            match self.agent.post(endpoint).send_json(&payload) {
                Ok(mut resp) => {
                    let status = resp.status().as_u16();
                    if status == 429 || status >= 500 {
                        let wait = resp
                            .headers()
                            .get("Retry-After")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| v.parse::<f64>().ok())
                            .unwrap_or_else(|| (1.5 * 2f64.powi(attempt as i32)).min(30.0));
                        last = format!("HTTP {status} from {endpoint}");
                        if more {
                            self.sleep(wait);
                            continue;
                        }
                        bail!(last);
                    }
                    if status >= 400 {
                        bail!("HTTP {status} from {endpoint}");
                    }
                    let body: Value = match resp.body_mut().read_json() {
                        Ok(b) => b,
                        Err(e) => {
                            last = format!("unreadable reply from {endpoint}: {e}");
                            if more {
                                self.sleep((2f64.powi(attempt as i32)).min(15.0));
                                continue;
                            }
                            bail!(last);
                        }
                    };
                    if let Some(errors) = body.get("errors").filter(|e| !e.is_null()) {
                        bail!("GraphQL error from {endpoint}: {errors}");
                    }
                    return body.get("data").cloned().ok_or_else(|| anyhow!("no data from {endpoint}"));
                }
                Err(e) => {
                    last = format!("request failed for {endpoint}: {e}");
                    if more {
                        self.sleep((2f64.powi(attempt as i32)).min(15.0));
                        continue;
                    }
                    bail!(last);
                }
            }
        }
        bail!("exhausted retries for {endpoint}: {last}")
    }

    /// Run a query, trying each endpoint in turn from the last one that worked.
    pub fn query(&mut self, query: &str, variables: Option<&Value>) -> Result<Value> {
        let n = self.endpoints.len();
        let mut errors = Vec::new();
        for offset in 0..n {
            let i = (self.active + offset) % n;
            match self.query_endpoint(&self.endpoints[i], query, variables) {
                Ok(data) => {
                    self.active = i;
                    return Ok(data);
                }
                Err(e) => errors.push(format!("{}: {e}", self.endpoints[i])),
            }
        }
        bail!("all GraphQL endpoints failed: {}", errors.join(" | "))
    }

    /// Refuse to run against a network other than the expected one.
    pub fn verify_chain(&self, expected: &str) -> Result<()> {
        for ep in &self.endpoints {
            let data = self.query_endpoint(ep, "{ chainIdentifier }", None)?;
            let got = data["chainIdentifier"].as_str().unwrap_or_default();
            if got != expected {
                bail!("chain ID mismatch on {ep}: expected {expected}, got {got}");
            }
        }
        Ok(())
    }
}
