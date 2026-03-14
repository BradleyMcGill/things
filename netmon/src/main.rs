use anyhow::{anyhow, Context, Result};
use axum::{
    extract::{Path as AxumPath, State},
    response::Html,
    routing::{get, post},
    Json, Router,
};
use clap::{Parser, Subcommand};
use reqwest::Client;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};
use tokio::time::sleep;

const DEFAULT_BIND: &str = "0.0.0.0:8765";
const DEFAULT_HOST_DB: &str = "netmon-host.db";
const DEFAULT_AGENT_DB: &str = "netmon-agent.db";
const INTERNET_TARGET: &str = "1.1.1.1";

#[derive(Parser)]
#[command(name = "netmon")]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Host {
        #[arg(long, default_value = DEFAULT_BIND)]
        bind: String,
        #[arg(long, default_value = DEFAULT_HOST_DB)]
        db: PathBuf,
    },
    Agent {
        #[arg(long)]
        host: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long, default_value = DEFAULT_AGENT_DB)]
        db: PathBuf,
    },
}

#[derive(Clone)]
struct AppState {
    db_path: Arc<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Sample {
    seq: i64,
    ts: String,
    gateway: String,
    local_ms: Option<i64>,
    internet_ms: Option<i64>,
}

#[derive(Debug, Serialize, Deserialize)]
struct IngestRequest {
    node_id: String,
    batch: Vec<Sample>,
}

#[derive(Debug, Serialize, Deserialize)]
struct IngestResponse {
    accepted_through: i64,
}

#[derive(Debug, Serialize)]
struct NodeSummary {
    node_id: String,
    last_seen: Option<String>,
    local_current: Option<i64>,
    internet_current: Option<i64>,
    status: String,
}

#[derive(Debug, Serialize)]
struct NodeHistory {
    node_id: String,
    samples: Vec<Sample>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Host { bind, db } => run_host(bind, db).await,
        Commands::Agent { host, name, db } => run_agent(host, name, db).await,
    }
}

async fn run_host(bind: String, db: PathBuf) -> Result<()> {
    init_host_db(&db)?;

    let state = AppState {
        db_path: Arc::new(db.clone()),
    };

    tokio::spawn(self_monitor(db.clone()));

    let app = Router::new()
        .route("/", get(dashboard_page))
        .route("/api/nodes", get(nodes_handler))
        .route("/api/history/:node", get(history_handler))
        .route("/ingest", post(ingest_handler))
        .with_state(state);

    let addr: SocketAddr = bind.parse().context("invalid bind address")?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("Host listening on http://{}", addr);
    axum::serve(listener, app).await?;
    Ok(())
}

async fn run_agent(host: String, name: Option<String>, db: PathBuf) -> Result<()> {
    init_agent_db(&db)?;

    let node = name.unwrap_or_else(hostname_string);
    let client = Client::new();
    let url = format!("{}/ingest", host.trim_end_matches('/'));

    loop {
        let gateway = detect_gateway().unwrap_or_else(|_| "192.168.1.1".to_string());

        let sample = Sample {
            seq: next_agent_seq(&db)?,
            ts: now_local_string(),
            gateway: gateway.clone(),
            local_ms: ping_ms(&gateway),
            internet_ms: ping_ms(INTERNET_TARGET),
        };

        store_pending(&db, &sample)?;
        let batch = pending_batch(&db, 100)?;

        if !batch.is_empty() {
            let req = IngestRequest {
                node_id: node.clone(),
                batch,
            };

            if let Ok(resp) = client.post(&url).json(&req).send().await {
                if resp.status().is_success() {
                    let ack: IngestResponse = resp.json().await?;
                    delete_pending(&db, ack.accepted_through)?;
                }
            }
        }

        sleep(Duration::from_secs(2)).await;
    }
}

async fn ingest_handler(
    State(state): State<AppState>,
    Json(req): Json<IngestRequest>,
) -> Json<IngestResponse> {
    let ack = insert_host_batch(&state.db_path, &req.node_id, &req.batch).unwrap_or(0);
    Json(IngestResponse {
        accepted_through: ack,
    })
}

async fn nodes_handler(State(state): State<AppState>) -> Json<Vec<NodeSummary>> {
    Json(list_nodes(&state.db_path).unwrap_or_default())
}

async fn history_handler(
    AxumPath(node): AxumPath<String>,
    State(state): State<AppState>,
) -> Json<NodeHistory> {
    Json(NodeHistory {
        node_id: node.clone(),
        samples: get_history(&state.db_path, &node, 3600).unwrap_or_default(),
    })
}

async fn dashboard_page() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

fn init_host_db(path: &Path) -> Result<()> {
    let conn = Connection::open(path)?;
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS samples(
            node_id TEXT NOT NULL,
            seq INTEGER NOT NULL,
            ts TEXT NOT NULL,
            gateway TEXT NOT NULL,
            local_ms INTEGER NULL,
            internet_ms INTEGER NULL,
            PRIMARY KEY (node_id, seq)
        );
        "#,
    )?;
    Ok(())
}

fn init_agent_db(path: &Path) -> Result<()> {
    let conn = Connection::open(path)?;
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS pending(
            seq INTEGER PRIMARY KEY,
            ts TEXT NOT NULL,
            gateway TEXT NOT NULL,
            local_ms INTEGER NULL,
            internet_ms INTEGER NULL
        );
        "#,
    )?;
    Ok(())
}

fn insert_host_batch(path: &Path, node: &str, batch: &[Sample]) -> Result<i64> {
    let mut conn = Connection::open(path)?;
    let tx = conn.transaction()?;

    let mut ack = 0_i64;
    for s in batch {
        tx.execute(
            r#"INSERT OR IGNORE INTO samples(node_id, seq, ts, gateway, local_ms, internet_ms)
               VALUES (?1, ?2, ?3, ?4, ?5, ?6)"#,
            params![node, s.seq, s.ts, s.gateway, s.local_ms, s.internet_ms],
        )?;
        ack = ack.max(s.seq);
    }

    tx.commit()?;
    Ok(ack)
}

fn list_nodes(path: &Path) -> Result<Vec<NodeSummary>> {
    let conn = Connection::open(path)?;
    let mut stmt = conn.prepare(
        r#"
        SELECT s.node_id, s.ts, s.local_ms, s.internet_ms
        FROM samples s
        INNER JOIN (
            SELECT node_id, MAX(seq) AS max_seq
            FROM samples
            GROUP BY node_id
        ) latest
        ON s.node_id = latest.node_id AND s.seq = latest.max_seq
        ORDER BY s.node_id ASC
        "#,
    )?;

    let rows = stmt.query_map([], |row| {
        let local_current: Option<i64> = row.get(2)?;
        let internet_current: Option<i64> = row.get(3)?;
        Ok(NodeSummary {
            node_id: row.get(0)?,
            last_seen: Some(row.get(1)?),
            local_current,
            internet_current,
            status: classify(local_current, internet_current).to_string(),
        })
    })?;

    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

fn get_history(path: &Path, node: &str, limit: usize) -> Result<Vec<Sample>> {
    let conn = Connection::open(path)?;
    let mut stmt = conn.prepare(
        r#"
        SELECT seq, ts, gateway, local_ms, internet_ms
        FROM samples
        WHERE node_id = ?1
        ORDER BY seq DESC
        LIMIT ?2
        "#,
    )?;

    let rows = stmt.query_map(params![node, limit as i64], |r| {
        Ok(Sample {
            seq: r.get(0)?,
            ts: r.get(1)?,
            gateway: r.get(2)?,
            local_ms: r.get(3)?,
            internet_ms: r.get(4)?,
        })
    })?;

    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    out.reverse();
    Ok(out)
}

fn next_agent_seq(path: &Path) -> Result<i64> {
    let conn = Connection::open(path)?;
    let seq: i64 =
        conn.query_row("SELECT COALESCE(MAX(seq), 0) + 1 FROM pending", [], |r| r.get(0))?;
    Ok(seq)
}

fn store_pending(path: &Path, s: &Sample) -> Result<()> {
    let conn = Connection::open(path)?;
    conn.execute(
        "INSERT OR IGNORE INTO pending(seq, ts, gateway, local_ms, internet_ms) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![s.seq, s.ts, s.gateway, s.local_ms, s.internet_ms],
    )?;
    Ok(())
}

fn pending_batch(path: &Path, limit: usize) -> Result<Vec<Sample>> {
    let conn = Connection::open(path)?;
    let mut stmt = conn.prepare(
        r#"
        SELECT seq, ts, gateway, local_ms, internet_ms
        FROM pending
        ORDER BY seq ASC
        LIMIT ?1
        "#,
    )?;

    let rows = stmt.query_map(params![limit as i64], |r| {
        Ok(Sample {
            seq: r.get(0)?,
            ts: r.get(1)?,
            gateway: r.get(2)?,
            local_ms: r.get(3)?,
            internet_ms: r.get(4)?,
        })
    })?;

    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

fn delete_pending(path: &Path, seq: i64) -> Result<()> {
    let conn = Connection::open(path)?;
    conn.execute("DELETE FROM pending WHERE seq <= ?1", params![seq])?;
    Ok(())
}

async fn self_monitor(db: PathBuf) {
    let node = format!("{}-host", hostname_string());

    loop {
        let gateway = detect_gateway().unwrap_or_else(|_| "192.168.1.1".to_string());

        let seq = next_host_seq(&db, &node).unwrap_or(1);
        let sample = Sample {
            seq,
            ts: now_local_string(),
            gateway: gateway.clone(),
            local_ms: ping_ms(&gateway),
            internet_ms: ping_ms(INTERNET_TARGET),
        };

        let _ = insert_host_batch(&db, &node, &[sample]);

        sleep(Duration::from_secs(1)).await;
    }
}

fn next_host_seq(path: &Path, node: &str) -> Result<i64> {
    let conn = Connection::open(path)?;
    let seq: i64 = conn.query_row(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM samples WHERE node_id = ?1",
        params![node],
        |r| r.get(0),
    )?;
    Ok(seq)
}

fn classify(local: Option<i64>, internet: Option<i64>) -> &'static str {
    match (local, internet) {
        (None, None) => "FULL OUTAGE",
        (None, Some(_)) => "LOCAL PACKET LOSS",
        (Some(l), _) if l >= 10 => "LOCAL ISSUE",
        (Some(_), None) => "INTERNET PACKET LOSS",
        (Some(_), Some(i)) if i >= 45 => "INTERNET ISSUE",
        (Some(l), Some(_)) if l >= 5 => "LOCAL DEGRADED",
        (Some(_), Some(i)) if i >= 25 => "INTERNET DEGRADED",
        _ => "OK",
    }
}

fn now_local_string() -> String {
    chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string()
}

fn hostname_string() -> String {
    hostname::get()
        .ok()
        .and_then(|s| s.into_string().ok())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "unknown-node".to_string())
}

fn detect_gateway() -> Result<String> {
    #[cfg(target_os = "windows")]
    {
        let output = Command::new("powershell")
            .args([
                "-NoProfile",
                "-Command",
                "(Get-NetRoute -DestinationPrefix '0.0.0.0/0' | Sort-Object RouteMetric | Select-Object -First 1).NextHop",
            ])
            .output()
            .context("failed to run PowerShell for gateway detection")?;

        let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if text.is_empty() {
            Err(anyhow!("gateway not found"))
        } else {
            Ok(text)
        }
    }

    #[cfg(not(target_os = "windows"))]
    {
        let output = Command::new("sh")
            .args(["-lc", "ip route | awk '/default/ {print $3; exit}'"])
            .output()
            .context("failed to run shell for gateway detection")?;

        let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if text.is_empty() {
            Err(anyhow!("gateway not found"))
        } else {
            Ok(text)
        }
    }
}

fn ping_ms(target: &str) -> Option<i64> {
    #[cfg(target_os = "windows")]
    let output = Command::new("ping")
        .args(["-n", "1", "-w", "1000", target])
        .output()
        .ok()?;

    #[cfg(not(target_os = "windows"))]
    let output = Command::new("ping")
        .args(["-c", "1", "-W", "1", target])
        .output()
        .ok()?;

    if !output.status.success() {
        return None;
    }

    let text = String::from_utf8_lossy(&output.stdout);
    parse_ping_ms(&text)
}

fn parse_ping_ms(text: &str) -> Option<i64> {
    let lower = text.to_lowercase();
    let idx = lower.find("time=").or_else(|| lower.find("time<"))?;
    let after = &lower[idx + 5..];

    let mut num = String::new();
    for ch in after.chars() {
        if ch.is_ascii_digit() || ch == '.' {
            num.push(ch);
        } else if !num.is_empty() {
            break;
        }
    }

    if num.is_empty() {
        None
    } else {
        num.parse::<f64>().ok().map(|v| v.round() as i64)
    }
}

const DASHBOARD_HTML: &str = r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>NetMon Dashboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>
body {
    font-family: Arial, sans-serif;
    margin: 24px;
    background: #111827;
    color: #f3f4f6;
}
h1 {
    margin-top: 0;
}
.controls {
    margin-bottom: 16px;
    display: flex;
    gap: 12px;
    align-items: center;
    flex-wrap: wrap;
}
select, button {
    padding: 8px 10px;
    border-radius: 8px;
    border: 1px solid #374151;
    background: #1f2937;
    color: #f3f4f6;
}
.card {
    background: #1f2937;
    border-radius: 12px;
    padding: 16px;
    margin-bottom: 16px;
}
.grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
    gap: 12px;
}
.metric {
    background: #111827;
    border-radius: 10px;
    padding: 12px;
}
.label {
    color: #9ca3af;
    font-size: 12px;
}
.value {
    font-size: 24px;
    margin-top: 6px;
}
canvas {
    background: #111827;
    border-radius: 12px;
    padding: 12px;
}
small {
    color: #9ca3af;
}
</style>
</head>
<body>
<h1>NetMon</h1>

<div class="controls">
    <label for="nodeSelect">Node</label>
    <select id="nodeSelect"></select>
    <button id="refreshBtn">Refresh now</button>
    <small>Auto-refresh every 5 seconds</small>
</div>

<div class="card">
    <div id="statusLine">Loading...</div>
</div>

<div class="card grid">
    <div class="metric">
        <div class="label">Current local latency</div>
        <div class="value" id="localCurrent">-</div>
    </div>
    <div class="metric">
        <div class="label">Current internet latency</div>
        <div class="value" id="internetCurrent">-</div>
    </div>
    <div class="metric">
        <div class="label">Last seen</div>
        <div class="value" id="lastSeen">-</div>
    </div>
    <div class="metric">
        <div class="label">Status</div>
        <div class="value" id="statusValue">-</div>
    </div>
</div>

<div class="card">
    <canvas id="historyChart" height="110"></canvas>
</div>

<script>
let chart = null;
let summaries = [];

function fmtMs(v) {
    return v === null || v === undefined ? "-" : `${v} ms`;
}

async function loadNodes() {
    const res = await fetch("/api/nodes");
    summaries = await res.json();

    const sel = document.getElementById("nodeSelect");
    const current = sel.value;
    sel.innerHTML = "";

    summaries.forEach(n => {
        const opt = document.createElement("option");
        opt.value = n.node_id;
        opt.textContent = n.node_id;
        sel.appendChild(opt);
    });

    if (current && summaries.some(n => n.node_id === current)) {
        sel.value = current;
    } else if (summaries.length) {
        sel.value = summaries[0].node_id;
    }
}

function updateSummaryCard(nodeId) {
    const s = summaries.find(x => x.node_id === nodeId);
    if (!s) return;

    document.getElementById("statusLine").textContent =
        `Node: ${s.node_id} | Status: ${s.status ?? "-"} | Last seen: ${s.last_seen ?? "-"}`;

    document.getElementById("localCurrent").textContent = fmtMs(s.local_current);
    document.getElementById("internetCurrent").textContent = fmtMs(s.internet_current);
    document.getElementById("lastSeen").textContent = s.last_seen ?? "-";
    document.getElementById("statusValue").textContent = s.status ?? "-";
}

async function loadHistory(nodeId) {
    const res = await fetch(`/api/history/${encodeURIComponent(nodeId)}`);
    const payload = await res.json();
    const data = payload.samples || [];

    const labels = data.map(d => d.ts);
    const local = data.map(d => d.local_ms);
    const internet = data.map(d => d.internet_ms);

    const ctx = document.getElementById("historyChart").getContext("2d");
    if (chart) chart.destroy();

    chart = new Chart(ctx, {
        type: "line",
        data: {
            labels,
            datasets: [
                {
                    label: "Local latency",
                    data: local,
                    borderColor: "#60a5fa",
                    pointRadius: 0,
                    spanGaps: false
                },
                {
                    label: "Internet latency",
                    data: internet,
                    borderColor: "#34d399",
                    pointRadius: 0,
                    spanGaps: false
                }
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: true,
            animation: false,
            interaction: { mode: "index", intersect: false },
            scales: {
                y: {
                    beginAtZero: true,
                    ticks: { color: "#d1d5db" },
                    grid: { color: "#374151" }
                },
                x: {
                    ticks: { color: "#d1d5db", maxTicksLimit: 10 },
                    grid: { color: "#374151" }
                }
            },
            plugins: {
                legend: {
                    labels: { color: "#f3f4f6" }
                }
            }
        }
    });
}

async function refreshAll() {
    await loadNodes();
    const nodeId = document.getElementById("nodeSelect").value;
    if (!nodeId) return;
    updateSummaryCard(nodeId);
    await loadHistory(nodeId);
}

document.getElementById("nodeSelect").addEventListener("change", async (e) => {
    updateSummaryCard(e.target.value);
    await loadHistory(e.target.value);
});

document.getElementById("refreshBtn").addEventListener("click", refreshAll);

refreshAll();
setInterval(refreshAll, 5000);
</script>
</body>
</html>
"##;