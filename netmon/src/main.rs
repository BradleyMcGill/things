use anyhow::{anyhow, Context, Result};
use axum::{
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode},
    response::Html,
    routing::{get, post},
    Json, Router,
};
use clap::{Parser, Subcommand};
use reqwest::Client;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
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
const DEFAULT_AGENT_INTERVAL_MS: u64 = 2000;
const DEFAULT_SELF_MONITOR_INTERVAL_MS: u64 = 1000;
const DEFAULT_RAW_RETENTION_DAYS: i64 = 7;
const DEFAULT_HISTORY_LIMIT: usize = 10_000;

const INTERNET_TARGETS: [&str; 2] = ["1.1.1.1", "8.8.8.8"];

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
        #[arg(long)]
        ingest_token: Option<String>,
        #[arg(long, default_value_t = DEFAULT_RAW_RETENTION_DAYS)]
        raw_retention_days: i64,
    },
    Agent {
        #[arg(long)]
        host: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long, default_value = DEFAULT_AGENT_DB)]
        db: PathBuf,
        #[arg(long)]
        ingest_token: Option<String>,
        #[arg(long, default_value_t = DEFAULT_AGENT_INTERVAL_MS)]
        interval_ms: u64,
    },
}

#[derive(Clone)]
struct AppState {
    db_path: Arc<PathBuf>,
    ingest_token: Arc<Option<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Sample {
    seq: i64,
    ts_utc: String,
    gateway: String,
    local_ms: Option<i64>,
    internet_ms: Option<i64>,
    internet_targets_ok: i64,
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
    last_seen_utc: Option<String>,
    age_seconds: Option<i64>,
    gateway: Option<String>,
    local_current: Option<i64>,
    internet_current: Option<i64>,
    internet_targets_ok_current: i64,
    local_loss_pct_5m: Option<f64>,
    internet_loss_pct_5m: Option<f64>,
    avg_local_ms_5m: Option<f64>,
    avg_internet_ms_5m: Option<f64>,
    p95_local_ms_5m: Option<i64>,
    p95_internet_ms_5m: Option<i64>,
    status: String,
}

#[derive(Debug, Serialize)]
struct NodeHistory {
    node_id: String,
    range_secs: i64,
    metrics: WindowMetrics,
    samples: Vec<Sample>,
}

#[derive(Debug, Clone, Serialize)]
struct WindowMetrics {
    samples: usize,
    local_loss_pct: Option<f64>,
    internet_loss_pct: Option<f64>,
    avg_local_ms: Option<f64>,
    avg_internet_ms: Option<f64>,
    p95_local_ms: Option<i64>,
    p95_internet_ms: Option<i64>,
    internet_targets_ok_avg: Option<f64>,
    state_counts: HashMap<String, usize>,
}

#[derive(Debug, Deserialize)]
struct HistoryQuery {
    range_secs: Option<i64>,
}

#[derive(Debug)]
struct LatestRow {
    node_id: String,
    ts_utc: String,
    gateway: String,
    local_ms: Option<i64>,
    internet_ms: Option<i64>,
    internet_targets_ok: i64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Host {
            bind,
            db,
            ingest_token,
            raw_retention_days,
        } => run_host(bind, db, ingest_token, raw_retention_days).await,
        Commands::Agent {
            host,
            name,
            db,
            ingest_token,
            interval_ms,
        } => run_agent(host, name, db, ingest_token, interval_ms).await,
    }
}

async fn run_host(
    bind: String,
    db: PathBuf,
    ingest_token: Option<String>,
    raw_retention_days: i64,
) -> Result<()> {
    init_host_db(&db)?;

    let state = AppState {
        db_path: Arc::new(db.clone()),
        ingest_token: Arc::new(ingest_token),
    };

    tokio::spawn(self_monitor(
        db.clone(),
        Duration::from_millis(DEFAULT_SELF_MONITOR_INTERVAL_MS),
    ));
    tokio::spawn(retention_cleanup(
        db.clone(),
        Duration::from_secs(3600),
        raw_retention_days,
    ));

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

async fn run_agent(
    host: String,
    name: Option<String>,
    db: PathBuf,
    ingest_token: Option<String>,
    interval_ms: u64,
) -> Result<()> {
    init_agent_db(&db)?;

    let node = name.unwrap_or_else(hostname_string);
    let client = Client::builder().timeout(Duration::from_secs(5)).build()?;
    let url = format!("{}/ingest", host.trim_end_matches('/'));

    loop {
        let sample = build_sample(&db)?;
        store_pending(&db, &sample)?;

        let batch = pending_batch(&db, 250)?;
        if !batch.is_empty() {
            let req = IngestRequest {
                node_id: node.clone(),
                batch,
            };

            let mut request = client.post(&url).json(&req);
            if let Some(token) = ingest_token.as_deref() {
                request = request.bearer_auth(token);
            }

            if let Ok(resp) = request.send().await {
                if resp.status().is_success() {
                    let ack: IngestResponse = resp.json().await?;
                    delete_pending(&db, ack.accepted_through)?;
                }
            }
        }

        sleep(Duration::from_millis(interval_ms)).await;
    }
}

async fn ingest_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<IngestRequest>,
) -> Result<Json<IngestResponse>, StatusCode> {
    if let Some(expected) = state.ingest_token.as_deref() {
        let provided = bearer_token(&headers).ok_or(StatusCode::UNAUTHORIZED)?;
        if provided != expected {
            return Err(StatusCode::UNAUTHORIZED);
        }
    }

    let db = state.db_path.clone();
    let node_id = req.node_id.clone();
    let batch = req.batch.clone();

    let ack = tokio::task::spawn_blocking(move || insert_host_batch(&db, &node_id, &batch))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(IngestResponse {
        accepted_through: ack,
    }))
}

async fn nodes_handler(State(state): State<AppState>) -> Json<Vec<NodeSummary>> {
    let db = state.db_path.clone();
    let rows = tokio::task::spawn_blocking(move || list_nodes(&db))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();

    Json(rows)
}

async fn history_handler(
    AxumPath(node): AxumPath<String>,
    Query(query): Query<HistoryQuery>,
    State(state): State<AppState>,
) -> Json<NodeHistory> {
    let db = state.db_path.clone();
    let range_secs = query.range_secs.unwrap_or(3600).clamp(60, 7 * 24 * 3600);
    let node_clone = node.clone();

    let (samples, metrics) =
        tokio::task::spawn_blocking(move || -> Result<(Vec<Sample>, WindowMetrics)> {
            let samples = get_history(&db, &node_clone, range_secs, DEFAULT_HISTORY_LIMIT)?;
            let metrics = metrics_from_samples(&samples);
            Ok((samples, metrics))
        })
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_else(|| (Vec::new(), WindowMetrics::empty()));

    Json(NodeHistory {
        node_id: node,
        range_secs,
        metrics,
        samples,
    })
}

async fn dashboard_page() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

fn init_host_db(path: &Path) -> Result<()> {
    let conn = open_db(path)?;

    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS samples(
            node_id TEXT NOT NULL,
            seq INTEGER NOT NULL,
            ts_utc TEXT NOT NULL,
            gateway TEXT NOT NULL,
            local_ms INTEGER NULL,
            internet_ms INTEGER NULL,
            internet_targets_ok INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (node_id, seq)
        );
        "#,
    )?;

    migrate_host_db(&conn)?;

    conn.execute_batch(
        r#"
        CREATE INDEX IF NOT EXISTS idx_samples_node_ts
        ON samples(node_id, ts_utc);

        CREATE INDEX IF NOT EXISTS idx_samples_ts
        ON samples(ts_utc);
        "#,
    )?;

    Ok(())
}

fn init_agent_db(path: &Path) -> Result<()> {
    let conn = open_db(path)?;

    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS pending(
            seq INTEGER PRIMARY KEY,
            ts_utc TEXT NOT NULL,
            gateway TEXT NOT NULL,
            local_ms INTEGER NULL,
            internet_ms INTEGER NULL,
            internet_targets_ok INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS meta(
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        INSERT OR IGNORE INTO meta(key, value) VALUES ('next_seq', '1');
        "#,
    )?;

    migrate_agent_db(&conn)?;
    Ok(())
}

fn open_db(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.busy_timeout(Duration::from_secs(3))?;
    Ok(conn)
}

fn column_exists(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({})", table))?;
    let rows = stmt.query_map([], |row| {
        let name: String = row.get(1)?;
        Ok(name)
    })?;

    for row in rows {
        if row? == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn migrate_host_db(conn: &Connection) -> Result<()> {
    let has_ts_utc = column_exists(conn, "samples", "ts_utc")?;
    if has_ts_utc {
        return Ok(());
    }

    conn.execute_batch(
        r#"
        ALTER TABLE samples RENAME TO samples_old;

        CREATE TABLE samples(
            node_id TEXT NOT NULL,
            seq INTEGER NOT NULL,
            ts_utc TEXT NOT NULL,
            gateway TEXT NOT NULL,
            local_ms INTEGER NULL,
            internet_ms INTEGER NULL,
            internet_targets_ok INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (node_id, seq)
        );

        INSERT INTO samples(node_id, seq, ts_utc, gateway, local_ms, internet_ms, internet_targets_ok)
        SELECT node_id, seq, ts, gateway, local_ms, internet_ms, 0
        FROM samples_old;

        DROP TABLE samples_old;
        "#,
    )?;

    Ok(())
}

fn migrate_agent_db(conn: &Connection) -> Result<()> {
    let has_ts_utc = column_exists(conn, "pending", "ts_utc")?;
    if has_ts_utc {
        return Ok(());
    }

    conn.execute_batch(
        r#"
        ALTER TABLE pending RENAME TO pending_old;

        CREATE TABLE pending(
            seq INTEGER PRIMARY KEY,
            ts_utc TEXT NOT NULL,
            gateway TEXT NOT NULL,
            local_ms INTEGER NULL,
            internet_ms INTEGER NULL,
            internet_targets_ok INTEGER NOT NULL DEFAULT 0
        );

        INSERT INTO pending(seq, ts_utc, gateway, local_ms, internet_ms, internet_targets_ok)
        SELECT seq, ts, gateway, local_ms, internet_ms, 0
        FROM pending_old;

        DROP TABLE pending_old;
        "#,
    )?;

    Ok(())
}

fn insert_host_batch(path: &Path, node: &str, batch: &[Sample]) -> Result<i64> {
    let mut conn = open_db(path)?;
    let tx = conn.transaction()?;

    let mut ack = 0_i64;
    for s in batch {
        tx.execute(
            r#"
            INSERT OR IGNORE INTO samples(
                node_id, seq, ts_utc, gateway, local_ms, internet_ms, internet_targets_ok
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            "#,
            params![
                node,
                s.seq,
                s.ts_utc,
                s.gateway,
                s.local_ms,
                s.internet_ms,
                s.internet_targets_ok
            ],
        )?;
        ack = ack.max(s.seq);
    }

    tx.commit()?;
    Ok(ack)
}

fn list_nodes(path: &Path) -> Result<Vec<NodeSummary>> {
    let conn = open_db(path)?;
    let mut stmt = conn.prepare(
        r#"
        SELECT s.node_id, s.ts_utc, s.gateway, s.local_ms, s.internet_ms, s.internet_targets_ok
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
        Ok(LatestRow {
            node_id: row.get(0)?,
            ts_utc: row.get(1)?,
            gateway: row.get(2)?,
            local_ms: row.get(3)?,
            internet_ms: row.get(4)?,
            internet_targets_ok: row.get(5)?,
        })
    })?;

    let mut out = Vec::new();
    for row in rows {
        let row = row?;
        let age_seconds = age_seconds_from_rfc3339(&row.ts_utc);
        let metrics = window_metrics_for_node(path, &row.node_id, 300)?;

        out.push(NodeSummary {
            node_id: row.node_id.clone(),
            last_seen_utc: Some(row.ts_utc.clone()),
            age_seconds,
            gateway: Some(row.gateway.clone()),
            local_current: row.local_ms,
            internet_current: row.internet_ms,
            internet_targets_ok_current: row.internet_targets_ok,
            local_loss_pct_5m: metrics.local_loss_pct,
            internet_loss_pct_5m: metrics.internet_loss_pct,
            avg_local_ms_5m: metrics.avg_local_ms,
            avg_internet_ms_5m: metrics.avg_internet_ms,
            p95_local_ms_5m: metrics.p95_local_ms,
            p95_internet_ms_5m: metrics.p95_internet_ms,
            status: classify_with_age(
                age_seconds,
                row.local_ms,
                row.internet_ms,
                row.internet_targets_ok,
            )
            .to_string(),
        });
    }

    Ok(out)
}

fn get_history(path: &Path, node: &str, range_secs: i64, limit: usize) -> Result<Vec<Sample>> {
    let conn = open_db(path)?;
    let cutoff = cutoff_rfc3339(range_secs);

    let mut stmt = conn.prepare(
        r#"
        SELECT seq, ts_utc, gateway, local_ms, internet_ms, internet_targets_ok
        FROM samples
        WHERE node_id = ?1
          AND ts_utc >= ?2
        ORDER BY ts_utc ASC
        LIMIT ?3
        "#,
    )?;

    let rows = stmt.query_map(params![node, cutoff, limit as i64], |r| {
        Ok(Sample {
            seq: r.get(0)?,
            ts_utc: r.get(1)?,
            gateway: r.get(2)?,
            local_ms: r.get(3)?,
            internet_ms: r.get(4)?,
            internet_targets_ok: r.get(5)?,
        })
    })?;

    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

fn next_agent_seq(path: &Path) -> Result<i64> {
    let mut conn = open_db(path)?;
    let tx = conn.transaction()?;

    let current: String = tx.query_row(
        "SELECT value FROM meta WHERE key = 'next_seq'",
        [],
        |r| r.get(0),
    )?;
    let seq = current
        .parse::<i64>()
        .context("invalid next_seq value in agent meta table")?;

    tx.execute(
        "UPDATE meta SET value = ?1 WHERE key = 'next_seq'",
        params![(seq + 1).to_string()],
    )?;

    tx.commit()?;
    Ok(seq)
}

fn store_pending(path: &Path, s: &Sample) -> Result<()> {
    let conn = open_db(path)?;
    conn.execute(
        r#"
        INSERT OR IGNORE INTO pending(
            seq, ts_utc, gateway, local_ms, internet_ms, internet_targets_ok
        )
        VALUES (?1, ?2, ?3, ?4, ?5, ?6)
        "#,
        params![
            s.seq,
            s.ts_utc,
            s.gateway,
            s.local_ms,
            s.internet_ms,
            s.internet_targets_ok
        ],
    )?;
    Ok(())
}

fn pending_batch(path: &Path, limit: usize) -> Result<Vec<Sample>> {
    let conn = open_db(path)?;
    let mut stmt = conn.prepare(
        r#"
        SELECT seq, ts_utc, gateway, local_ms, internet_ms, internet_targets_ok
        FROM pending
        ORDER BY seq ASC
        LIMIT ?1
        "#,
    )?;

    let rows = stmt.query_map(params![limit as i64], |r| {
        Ok(Sample {
            seq: r.get(0)?,
            ts_utc: r.get(1)?,
            gateway: r.get(2)?,
            local_ms: r.get(3)?,
            internet_ms: r.get(4)?,
            internet_targets_ok: r.get(5)?,
        })
    })?;

    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

fn delete_pending(path: &Path, seq: i64) -> Result<()> {
    let conn = open_db(path)?;
    conn.execute("DELETE FROM pending WHERE seq <= ?1", params![seq])?;
    Ok(())
}

async fn self_monitor(db: PathBuf, interval: Duration) {
    let node = format!("{}-host", hostname_string());

    loop {
        let result = (|| -> Result<()> {
            let seq = next_host_seq(&db, &node)?;
            let sample = build_host_sample(seq)?;
            insert_host_batch(&db, &node, &[sample])?;
            Ok(())
        })();

        if result.is_err() {}

        sleep(interval).await;
    }
}

async fn retention_cleanup(db: PathBuf, interval: Duration, raw_retention_days: i64) {
    loop {
        let _ = cleanup_old_samples(&db, raw_retention_days);
        sleep(interval).await;
    }
}

fn cleanup_old_samples(path: &Path, retention_days: i64) -> Result<()> {
    let cutoff = chrono::Utc::now() - chrono::Duration::days(retention_days);
    let conn = open_db(path)?;
    conn.execute(
        "DELETE FROM samples WHERE ts_utc < ?1",
        params![cutoff.to_rfc3339()],
    )?;
    Ok(())
}

fn next_host_seq(path: &Path, node: &str) -> Result<i64> {
    let conn = open_db(path)?;
    let seq: i64 = conn.query_row(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM samples WHERE node_id = ?1",
        params![node],
        |r| r.get(0),
    )?;
    Ok(seq)
}

fn build_sample(agent_db: &Path) -> Result<Sample> {
    let seq = next_agent_seq(agent_db)?;
    build_host_sample(seq)
}

fn build_host_sample(seq: i64) -> Result<Sample> {
    let gateway = detect_gateway().ok();
    let local_ms = gateway.as_deref().and_then(ping_ms);

    let internet_results: Vec<Option<i64>> = INTERNET_TARGETS.iter().map(|t| ping_ms(t)).collect();
    let internet_targets_ok = internet_results.iter().filter(|x| x.is_some()).count() as i64;
    let internet_ms = aggregate_internet_latency(&internet_results);

    Ok(Sample {
        seq,
        ts_utc: now_utc_string(),
        gateway: gateway.unwrap_or_else(|| "unknown".to_string()),
        local_ms,
        internet_ms,
        internet_targets_ok,
    })
}

fn aggregate_internet_latency(values: &[Option<i64>]) -> Option<i64> {
    let mut good: Vec<i64> = values.iter().copied().flatten().collect();
    if good.is_empty() {
        return None;
    }
    good.sort_unstable();
    Some(good[good.len() / 2])
}

fn classify_with_age(
    age_seconds: Option<i64>,
    local: Option<i64>,
    internet: Option<i64>,
    internet_targets_ok: i64,
) -> &'static str {
    match age_seconds {
        None => return "OFFLINE",
        Some(age) if age > 30 => return "OFFLINE",
        Some(age) if age > 10 => return "DELAYED",
        _ => {}
    }

    match (local, internet) {
        (None, None) => "FULL OUTAGE",
        (None, Some(_)) => "LAN/GATEWAY DOWN",
        (Some(l), _) if l >= 20 => "LAN ISSUE",
        (Some(l), _) if l >= 8 => "LAN DEGRADED",
        (Some(_), None) => "WAN DOWN",
        (Some(_), Some(_)) if internet_targets_ok == 1 => "WAN PARTIAL",
        (Some(_), Some(i)) if i >= 60 => "WAN ISSUE",
        (Some(_), Some(i)) if i >= 30 => "WAN DEGRADED",
        _ => "OK",
    }
}

fn now_utc_string() -> String {
    chrono::Utc::now().to_rfc3339()
}

fn cutoff_rfc3339(range_secs: i64) -> String {
    (chrono::Utc::now() - chrono::Duration::seconds(range_secs)).to_rfc3339()
}

fn age_seconds_from_rfc3339(ts: &str) -> Option<i64> {
    let dt = chrono::DateTime::parse_from_rfc3339(ts).ok()?;
    Some(
        chrono::Utc::now()
            .signed_duration_since(dt.with_timezone(&chrono::Utc))
            .num_seconds(),
    )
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

    let idx = lower
        .find("time=")
        .or_else(|| lower.find("time<"))
        .or_else(|| lower.find("time "))?;

    let after = if lower[idx..].starts_with("time=") || lower[idx..].starts_with("time<") {
        &lower[idx + 5..]
    } else {
        &lower[idx + 4..]
    };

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

fn window_metrics_for_node(path: &Path, node: &str, range_secs: i64) -> Result<WindowMetrics> {
    let samples = get_history(path, node, range_secs, DEFAULT_HISTORY_LIMIT)?;
    Ok(metrics_from_samples(&samples))
}

fn metrics_from_samples(samples: &[Sample]) -> WindowMetrics {
    if samples.is_empty() {
        return WindowMetrics::empty();
    }

    let mut local_vals = Vec::new();
    let mut internet_vals = Vec::new();
    let mut internet_targets_ok_sum = 0_i64;
    let mut state_counts = HashMap::new();

    for s in samples {
        if let Some(v) = s.local_ms {
            local_vals.push(v);
        }
        if let Some(v) = s.internet_ms {
            internet_vals.push(v);
        }
        internet_targets_ok_sum += s.internet_targets_ok;

        let state = classify_with_age(Some(0), s.local_ms, s.internet_ms, s.internet_targets_ok);
        *state_counts.entry(state.to_string()).or_insert(0) += 1;
    }

    let total = samples.len();
    let local_ok = local_vals.len();
    let internet_ok = internet_vals.len();

    WindowMetrics {
        samples: total,
        local_loss_pct: Some(percent_loss(total, local_ok)),
        internet_loss_pct: Some(percent_loss(total, internet_ok)),
        avg_local_ms: mean_i64(&local_vals),
        avg_internet_ms: mean_i64(&internet_vals),
        p95_local_ms: percentile(&local_vals, 95.0),
        p95_internet_ms: percentile(&internet_vals, 95.0),
        internet_targets_ok_avg: Some(internet_targets_ok_sum as f64 / total as f64),
        state_counts,
    }
}

impl WindowMetrics {
    fn empty() -> Self {
        Self {
            samples: 0,
            local_loss_pct: None,
            internet_loss_pct: None,
            avg_local_ms: None,
            avg_internet_ms: None,
            p95_local_ms: None,
            p95_internet_ms: None,
            internet_targets_ok_avg: None,
            state_counts: HashMap::new(),
        }
    }
}

fn percent_loss(total: usize, ok: usize) -> f64 {
    if total == 0 {
        0.0
    } else {
        ((total - ok) as f64 / total as f64) * 100.0
    }
}

fn mean_i64(values: &[i64]) -> Option<f64> {
    if values.is_empty() {
        None
    } else {
        Some(values.iter().sum::<i64>() as f64 / values.len() as f64)
    }
}

fn percentile(values: &[i64], pct: f64) -> Option<i64> {
    if values.is_empty() {
        return None;
    }

    let mut sorted = values.to_vec();
    sorted.sort_unstable();

    let idx = (((pct / 100.0) * (sorted.len() as f64 - 1.0)).round() as usize)
        .min(sorted.len().saturating_sub(1));
    sorted.get(idx).copied()
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(axum::http::header::AUTHORIZATION)?;
    let s = value.to_str().ok()?;
    s.strip_prefix("Bearer ").map(str::trim)
}

const DASHBOARD_HTML: &str = r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>NetMon Dashboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>
:root {
    --bg: #0b1020;
    --panel: #131a2a;
    --panel-2: #0f1727;
    --text: #e5e7eb;
    --muted: #9ca3af;
    --line: #263147;
    --good: #10b981;
    --warn: #f59e0b;
    --bad: #ef4444;
    --info: #60a5fa;
}
* { box-sizing: border-box; }
body {
    margin: 0;
    padding: 24px;
    background: var(--bg);
    color: var(--text);
    font-family: Inter, Arial, sans-serif;
}
h1, h2, h3 {
    margin: 0;
}
.page {
    display: grid;
    grid-template-columns: 360px 1fr;
    gap: 16px;
}
@media (max-width: 1100px) {
    .page {
        grid-template-columns: 1fr;
    }
}
.card {
    background: var(--panel);
    border: 1px solid var(--line);
    border-radius: 14px;
    padding: 16px;
}
.controls {
    display: flex;
    flex-wrap: wrap;
    gap: 10px;
    align-items: center;
}
label {
    color: var(--muted);
    font-size: 13px;
}
select, button, input[type="checkbox"] {
    accent-color: var(--info);
}
select, button {
    background: var(--panel-2);
    color: var(--text);
    border: 1px solid var(--line);
    border-radius: 10px;
    padding: 8px 10px;
}
button { cursor: pointer; }
.sidebar {
    display: grid;
    gap: 16px;
}
.summary-list {
    display: grid;
    gap: 10px;
    max-height: 65vh;
    overflow: auto;
}
.node-item {
    border: 1px solid var(--line);
    background: var(--panel-2);
    border-radius: 12px;
    padding: 12px;
    cursor: pointer;
}
.node-item.active {
    outline: 2px solid var(--info);
}
.node-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
}
.node-title {
    font-weight: 700;
}
.badge {
    border-radius: 999px;
    padding: 4px 9px;
    font-size: 12px;
    font-weight: 700;
    color: white;
    white-space: nowrap;
}
.badge.ok { background: var(--good); }
.badge.warn { background: var(--warn); color: #111827; }
.badge.bad { background: var(--bad); }
.badge.info { background: var(--info); color: #111827; }
.muted {
    color: var(--muted);
}
.small {
    font-size: 12px;
}
.grid {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 12px;
}
@media (max-width: 1100px) {
    .grid {
        grid-template-columns: repeat(3, minmax(0, 1fr));
    }
}
@media (max-width: 900px) {
    .grid {
        grid-template-columns: repeat(2, minmax(0, 1fr));
    }
}
@media (max-width: 560px) {
    .grid {
        grid-template-columns: 1fr;
    }
}
.metric {
    background: var(--panel-2);
    border: 1px solid var(--line);
    border-radius: 12px;
    padding: 14px;
}
.metric .label {
    color: var(--muted);
    font-size: 12px;
}
.metric .value {
    margin-top: 8px;
    font-size: 28px;
    font-weight: 800;
}
.metric .sub {
    margin-top: 6px;
    color: var(--muted);
    font-size: 12px;
}
.main {
    display: grid;
    gap: 16px;
}
.header-row {
    display: flex;
    justify-content: space-between;
    align-items: start;
    gap: 12px;
    flex-wrap: wrap;
}
.table-wrap {
    overflow: auto;
}
table {
    width: 100%;
    border-collapse: collapse;
}
th, td {
    text-align: left;
    padding: 10px 8px;
    border-bottom: 1px solid var(--line);
    font-size: 14px;
}
th {
    color: var(--muted);
    font-weight: 600;
}
canvas {
    background: var(--panel-2);
    border: 1px solid var(--line);
    border-radius: 12px;
    padding: 12px;
}
.footer-note {
    color: var(--muted);
    font-size: 12px;
}
.kv {
    display: grid;
    grid-template-columns: 130px 1fr;
    gap: 8px;
    margin-top: 10px;
}
.pill {
    display: inline-block;
    padding: 3px 8px;
    border-radius: 999px;
    border: 1px solid var(--line);
    background: var(--panel-2);
    color: var(--muted);
    font-size: 12px;
}
</style>
</head>
<body>
<div class="page">
    <div class="sidebar">
        <div class="card">
            <div class="controls">
                <div>
                    <label for="rangeSelect">Range</label><br />
                    <select id="rangeSelect">
                        <option value="300">Last 5 minutes</option>
                        <option value="3600" selected>Last 1 hour</option>
                        <option value="86400">Last 24 hours</option>
                        <option value="604800">Last 7 days</option>
                    </select>
                </div>
                <div>
                    <label for="refreshInterval">Refresh</label><br />
                    <select id="refreshInterval">
                        <option value="5000" selected>5s</option>
                        <option value="10000">10s</option>
                        <option value="30000">30s</option>
                        <option value="60000">60s</option>
                    </select>
                </div>
                <div>
                    <label>&nbsp;</label><br />
                    <button id="refreshBtn">Refresh now</button>
                </div>
            </div>
            <div style="margin-top: 12px;">
                <label><input id="onlyBadToggle" type="checkbox" /> Show only unhealthy nodes</label>
            </div>
        </div>

        <div class="card">
            <div class="header-row">
                <h3>Nodes</h3>
                <span class="pill" id="nodeCountPill">0 nodes</span>
            </div>
            <div class="summary-list" id="nodeList"></div>
        </div>
    </div>

    <div class="main">
        <div class="card">
            <div class="header-row">
                <div>
                    <h2 id="titleNode">NetMon</h2>
                    <div class="muted small" id="statusLine">Loading...</div>
                </div>
                <div id="statusBadge"></div>
            </div>
            <div class="kv small" style="margin-top: 14px;">
                <div class="muted">Gateway</div><div id="gatewayValue">-</div>
                <div class="muted">Last seen</div><div id="lastSeenValue">-</div>
                <div class="muted">Age</div><div id="ageValue">-</div>
                <div class="muted">Internet targets OK</div><div id="targetsOkValue">-</div>
            </div>
        </div>

        <div class="grid">
            <div class="metric">
                <div class="label">Current local latency</div>
                <div class="value" id="localCurrent">-</div>
                <div class="sub">Gateway round-trip</div>
            </div>
            <div class="metric">
                <div class="label">Current internet latency</div>
                <div class="value" id="internetCurrent">-</div>
                <div class="sub">Median of external targets</div>
            </div>
            <div class="metric">
                <div class="label">Local baseline</div>
                <div class="value" id="baselineLocal">-</div>
                <div class="sub">Robust moving baseline</div>
            </div>
            <div class="metric">
                <div class="label">Internet baseline</div>
                <div class="value" id="baselineInternet">-</div>
                <div class="sub">Robust moving baseline</div>
            </div>
            <div class="metric">
                <div class="label">Local delta</div>
                <div class="value" id="baselineDeltaLocal">-</div>
                <div class="sub">Current minus local baseline</div>
            </div>
            <div class="metric">
                <div class="label">Internet delta</div>
                <div class="value" id="baselineDeltaInternet">-</div>
                <div class="sub">Current minus internet baseline</div>
            </div>
            <div class="metric">
                <div class="label">Local loss</div>
                <div class="value" id="localLoss">-</div>
                <div class="sub">Over selected range</div>
            </div>
            <div class="metric">
                <div class="label">Internet loss</div>
                <div class="value" id="internetLoss">-</div>
                <div class="sub">Over selected range</div>
            </div>
            <div class="metric">
                <div class="label">Avg local latency</div>
                <div class="value" id="avgLocal">-</div>
                <div class="sub">Over selected range</div>
            </div>
            <div class="metric">
                <div class="label">Avg internet latency</div>
                <div class="value" id="avgInternet">-</div>
                <div class="sub">Over selected range</div>
            </div>
            <div class="metric">
                <div class="label">P95 local latency</div>
                <div class="value" id="p95Local">-</div>
                <div class="sub">Over selected range</div>
            </div>
            <div class="metric">
                <div class="label">P95 internet latency</div>
                <div class="value" id="p95Internet">-</div>
                <div class="sub">Over selected range</div>
            </div>
        </div>

        <div class="card">
            <div class="header-row">
                <h3>Latency history</h3>
                <span class="footer-note">Baselines are robust rolling medians with clipped drift, so spikes move them slowly</span>
            </div>
            <canvas id="historyChart" height="110"></canvas>
        </div>

        <div class="card">
            <div class="header-row">
                <h3>State mix in selected range</h3>
                <span class="footer-note">Based on each sample</span>
            </div>
            <div class="table-wrap">
                <table>
                    <thead>
                        <tr>
                            <th>State</th>
                            <th>Samples</th>
                        </tr>
                    </thead>
                    <tbody id="stateTableBody"></tbody>
                </table>
            </div>
        </div>
    </div>
</div>

<script>
let chart = null;
let summaries = [];
let selectedNode = null;
let refreshTimer = null;
const nodeDomMap = new Map();

function fmtMs(v) {
    return v === null || v === undefined ? "-" : `${Math.round(v)} ms`;
}

function fmtSignedMs(v) {
    if (v === null || v === undefined) return "-";
    const rounded = Math.round(v);
    return `${rounded >= 0 ? "+" : ""}${rounded} ms`;
}

function fmtPct(v) {
    return v === null || v === undefined ? "-" : `${v.toFixed(1)}%`;
}

function fmtDate(v) {
    if (!v) return "-";
    const d = new Date(v);
    return isNaN(d.getTime()) ? v : d.toLocaleString();
}

function fmtAge(seconds) {
    if (seconds === null || seconds === undefined) return "-";
    if (seconds < 60) return `${seconds}s`;
    if (seconds < 3600) return `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
    const h = Math.floor(seconds / 3600);
    const m = Math.floor((seconds % 3600) / 60);
    return `${h}h ${m}m`;
}

function badgeClass(status) {
    if (!status) return "info";
    if (status === "OK") return "ok";
    if (status === "DELAYED") return "info";
    if (status.includes("DEGRADED") || status.includes("PARTIAL")) return "warn";
    return "bad";
}

function unhealthy(status) {
    return status && status !== "OK";
}

function sortedSummaries(items) {
    const severity = {
        "OFFLINE": 100,
        "FULL OUTAGE": 95,
        "LAN/GATEWAY DOWN": 90,
        "WAN DOWN": 85,
        "LAN ISSUE": 80,
        "WAN ISSUE": 75,
        "WAN PARTIAL": 70,
        "LAN DEGRADED": 60,
        "WAN DEGRADED": 55,
        "DELAYED": 40,
        "OK": 0
    };

    return [...items].sort((a, b) => {
        const sa = severity[a.status] ?? 10;
        const sb = severity[b.status] ?? 10;
        if (sb !== sa) return sb - sa;
        return a.node_id.localeCompare(b.node_id);
    });
}

async function loadNodes() {
    const res = await fetch("/api/nodes");
    summaries = await res.json();
}

function createOrUpdateNodeElement(node) {
    let el = nodeDomMap.get(node.node_id);
    if (!el) {
        el = document.createElement("div");
        el.className = "node-item";
        el.addEventListener("click", async () => {
            selectedNode = node.node_id;
            renderNodeList();
            updateSummaryCard(node.node_id);
            await loadHistory(node.node_id);
        });
        nodeDomMap.set(node.node_id, el);
    }

    el.classList.toggle("active", node.node_id === selectedNode);
    el.innerHTML = `
        <div class="node-top">
            <div class="node-title">${escapeHtml(node.node_id)}</div>
            <span class="badge ${badgeClass(node.status)}">${escapeHtml(node.status)}</span>
        </div>
        <div class="small muted" style="margin-top: 8px;">
            Last seen: ${escapeHtml(fmtDate(node.last_seen_utc))}
        </div>
        <div class="small muted" style="margin-top: 4px;">
            Local: ${escapeHtml(fmtMs(node.local_current))} · Internet: ${escapeHtml(fmtMs(node.internet_current))}
        </div>
        <div class="small muted" style="margin-top: 4px;">
            5m loss: local ${escapeHtml(fmtPct(node.local_loss_pct_5m))} · internet ${escapeHtml(fmtPct(node.internet_loss_pct_5m))}
        </div>
    `;
    return el;
}

function renderNodeList() {
    const wrap = document.getElementById("nodeList");
    const onlyBad = document.getElementById("onlyBadToggle").checked;
    const filtered = sortedSummaries(
        onlyBad ? summaries.filter(s => unhealthy(s.status)) : summaries
    );

    document.getElementById("nodeCountPill").textContent = `${filtered.length} node${filtered.length === 1 ? "" : "s"}`;

    if (!selectedNode || !filtered.some(s => s.node_id === selectedNode)) {
        selectedNode = filtered[0]?.node_id ?? null;
    }

    const visibleIds = new Set(filtered.map(n => n.node_id));

    for (const [nodeId, el] of nodeDomMap.entries()) {
        if (!visibleIds.has(nodeId) && el.parentElement === wrap) {
            wrap.removeChild(el);
        }
    }

    filtered.forEach((node, index) => {
        const el = createOrUpdateNodeElement(node);
        const currentChild = wrap.children[index];
        if (currentChild !== el) {
            wrap.insertBefore(el, currentChild || null);
        }
    });

    for (const node of filtered) {
        const el = nodeDomMap.get(node.node_id);
        if (el) {
            el.classList.toggle("active", node.node_id === selectedNode);
        }
    }
}

function updateSummaryCard(nodeId) {
    const s = summaries.find(x => x.node_id === nodeId);
    if (!s) return;

    document.getElementById("titleNode").textContent = s.node_id;
    document.getElementById("statusLine").textContent =
        `Status ${s.status} · 5m local loss ${fmtPct(s.local_loss_pct_5m)} · 5m internet loss ${fmtPct(s.internet_loss_pct_5m)}`;

    document.getElementById("statusBadge").innerHTML =
        `<span class="badge ${badgeClass(s.status)}">${escapeHtml(s.status)}</span>`;

    document.getElementById("gatewayValue").textContent = s.gateway ?? "-";
    document.getElementById("lastSeenValue").textContent = fmtDate(s.last_seen_utc);
    document.getElementById("ageValue").textContent = fmtAge(s.age_seconds);
    document.getElementById("targetsOkValue").textContent = `${s.internet_targets_ok_current ?? 0} / 2`;

    document.getElementById("localCurrent").textContent = fmtMs(s.local_current);
    document.getElementById("internetCurrent").textContent = fmtMs(s.internet_current);
    document.getElementById("localLoss").textContent = fmtPct(s.local_loss_pct_5m);
    document.getElementById("internetLoss").textContent = fmtPct(s.internet_loss_pct_5m);
    document.getElementById("avgLocal").textContent = fmtMs(s.avg_local_ms_5m);
    document.getElementById("avgInternet").textContent = fmtMs(s.avg_internet_ms_5m);
    document.getElementById("p95Local").textContent = fmtMs(s.p95_local_ms_5m);
    document.getElementById("p95Internet").textContent = fmtMs(s.p95_internet_ms_5m);
}

function median(values) {
    const xs = values
        .filter(v => v !== null && v !== undefined && Number.isFinite(v))
        .slice()
        .sort((a, b) => a - b);

    if (xs.length === 0) return null;

    const mid = Math.floor(xs.length / 2);
    return xs.length % 2 === 0 ? (xs[mid - 1] + xs[mid]) / 2 : xs[mid];
}

function robustMovingBaseline(values) {
    const validCount = values.filter(v => v !== null && v !== undefined).length;
    if (validCount === 0) {
        return values.map(() => null);
    }

    const windowSize =
        values.length >= 240 ? 61 :
        values.length >= 120 ? 41 :
        values.length >= 60 ? 31 :
        15;

    const out = [];
    let baseline = null;

    for (let i = 0; i < values.length; i++) {
        const start = Math.max(0, i - windowSize + 1);
        const window = values.slice(start, i + 1).filter(v => v !== null && v !== undefined);
        const med = median(window);

        if (med === null) {
            out.push(baseline === null ? null : Math.round(baseline));
            continue;
        }

        if (baseline === null) {
            baseline = med;
            out.push(Math.round(baseline));
            continue;
        }

        const deviations = window.map(v => Math.abs(v - med));
        const mad = median(deviations) ?? 0;
        const robustScale = Math.max(2, mad * 1.4826, med * 0.08);
        const desired = med;
        const diff = desired - baseline;
        const maxStep = Math.max(1, robustScale * 0.35);

        if (Math.abs(diff) <= maxStep) {
            baseline = desired;
        } else {
            baseline += Math.sign(diff) * maxStep;
        }

        out.push(Math.round(baseline));
    }

    return out;
}

function renderOrUpdateChart(labels, local, internet, localBaseline, internetBaseline) {
    const ctx = document.getElementById("historyChart").getContext("2d");

    if (!chart) {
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
                        spanGaps: false,
                        tension: 0.15
                    },
                    {
                        label: "Internet latency",
                        data: internet,
                        borderColor: "#34d399",
                        pointRadius: 0,
                        spanGaps: false,
                        tension: 0.15
                    },
                    {
                        label: "Local baseline",
                        data: localBaseline,
                        borderColor: "#c084fc",
                        borderDash: [8, 6],
                        pointRadius: 0,
                        spanGaps: true,
                        tension: 0.12
                    },
                    {
                        label: "Internet baseline",
                        data: internetBaseline,
                        borderColor: "#f59e0b",
                        borderDash: [8, 6],
                        pointRadius: 0,
                        spanGaps: true,
                        tension: 0.12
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
                        grid: { color: "#263147" }
                    },
                    x: {
                        ticks: { color: "#d1d5db", maxTicksLimit: 10 },
                        grid: { color: "#263147" }
                    }
                },
                plugins: {
                    legend: {
                        labels: { color: "#f3f4f6" }
                    }
                }
            }
        });
        return;
    }

    chart.data.labels = labels;
    chart.data.datasets[0].data = local;
    chart.data.datasets[1].data = internet;
    chart.data.datasets[2].data = localBaseline;
    chart.data.datasets[3].data = internetBaseline;
    chart.update("none");
}

function updateStateTable(stateCounts) {
    const stateBody = document.getElementById("stateTableBody");
    stateBody.innerHTML = "";
    const states = Object.entries(stateCounts || {}).sort((a, b) => b[1] - a[1]);
    for (const [state, count] of states) {
        const tr = document.createElement("tr");
        tr.innerHTML = `<td>${escapeHtml(state)}</td><td>${count}</td>`;
        stateBody.appendChild(tr);
    }
}

function latestValue(arr) {
    return arr.length ? arr[arr.length - 1] : null;
}

function delta(current, baseline) {
    if (
        current === null || current === undefined ||
        baseline === null || baseline === undefined
    ) {
        return null;
    }
    return current - baseline;
}

async function loadHistory(nodeId) {
    const rangeSecs = document.getElementById("rangeSelect").value;
    const res = await fetch(`/api/history/${encodeURIComponent(nodeId)}?range_secs=${encodeURIComponent(rangeSecs)}`);
    const payload = await res.json();
    const data = payload.samples || [];
    const metrics = payload.metrics || {};

    const labels = data.map(d => new Date(d.ts_utc).toLocaleTimeString());
    const local = data.map(d => d.local_ms);
    const internet = data.map(d => d.internet_ms);
    const localBaseline = robustMovingBaseline(local);
    const internetBaseline = robustMovingBaseline(internet);

    renderOrUpdateChart(labels, local, internet, localBaseline, internetBaseline);

    document.getElementById("localLoss").textContent = fmtPct(metrics.local_loss_pct);
    document.getElementById("internetLoss").textContent = fmtPct(metrics.internet_loss_pct);
    document.getElementById("avgLocal").textContent = fmtMs(metrics.avg_local_ms);
    document.getElementById("avgInternet").textContent = fmtMs(metrics.avg_internet_ms);
    document.getElementById("p95Local").textContent = fmtMs(metrics.p95_local_ms);
    document.getElementById("p95Internet").textContent = fmtMs(metrics.p95_internet_ms);

    const currentLocal = latestValue(local);
    const currentInternet = latestValue(internet);
    const currentLocalBaseline = latestValue(localBaseline);
    const currentInternetBaseline = latestValue(internetBaseline);

    document.getElementById("baselineLocal").textContent = fmtMs(currentLocalBaseline);
    document.getElementById("baselineInternet").textContent = fmtMs(currentInternetBaseline);
    document.getElementById("baselineDeltaLocal").textContent = fmtSignedMs(delta(currentLocal, currentLocalBaseline));
    document.getElementById("baselineDeltaInternet").textContent = fmtSignedMs(delta(currentInternet, currentInternetBaseline));

    updateStateTable(metrics.state_counts || {});
}

async function refreshAll() {
    await loadNodes();
    renderNodeList();

    if (!selectedNode) {
        document.getElementById("statusLine").textContent = "No data yet";
        return;
    }

    updateSummaryCard(selectedNode);
    await loadHistory(selectedNode);
}

function scheduleRefresh() {
    if (refreshTimer) clearInterval(refreshTimer);
    const ms = Number(document.getElementById("refreshInterval").value || "5000");
    refreshTimer = setInterval(refreshAll, ms);
}

function escapeHtml(s) {
    return String(s ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#039;");
}

document.getElementById("refreshBtn").addEventListener("click", refreshAll);
document.getElementById("onlyBadToggle").addEventListener("change", refreshAll);
document.getElementById("rangeSelect").addEventListener("change", async () => {
    if (selectedNode) {
        updateSummaryCard(selectedNode);
        await loadHistory(selectedNode);
    }
});
document.getElementById("refreshInterval").addEventListener("change", scheduleRefresh);

refreshAll();
scheduleRefresh();
</script>
</body>
</html>
"##;
