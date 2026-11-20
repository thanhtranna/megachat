use axum::{
    extract::{Path, State},
    routing::{get, post},
    Json, Router,
};
use async_nats::Client as NatsClient;
use dashmap::DashMap;
use futures::StreamExt;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use redis::{aio::MultiplexedConnection, AsyncCommands};
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tracing::{error, info, warn};

/// Presence status for a single user-device pair.
/// Uses Last-Writer-Wins (LWW) semantics for CRDT conflict resolution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresenceEntry {
    pub user_id: String,
    pub device_id: String,
    pub status: PresenceStatus,
    pub timestamp_ms: u64,
    pub server_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PresenceStatus {
    Online,
    Away,
    Dnd,
    Typing,
    Offline,
}

/// High-performance presence store using DashMap (sharded concurrent HashMap).
///
/// Design rationale for 50M users:
/// - DashMap uses ~256 shards internally, giving us lock-free reads and
///   sharded writes — no single bottleneck even at millions of concurrent updates.
/// - Each entry is ~200 bytes, so 5M online users ≈ 1GB RAM per pod.
/// - LWW-Register CRDT: concurrent updates from different pods resolve
///   by keeping the entry with the highest timestamp. No coordination needed.
/// - Heartbeat timeout: entries not refreshed within 90s are evicted.
pub struct PresenceStore {
    /// user_id -> map of device_id -> PresenceEntry
    entries: DashMap<String, DashMap<String, PresenceEntry>>,
    heartbeat_timeout_ms: u64,
    #[allow(dead_code)]
    server_id: String,
}

impl PresenceStore {
    pub fn new(server_id: String, heartbeat_timeout: Duration) -> Self {
        Self {
            entries: DashMap::with_capacity(1_000_000),
            heartbeat_timeout_ms: heartbeat_timeout.as_millis() as u64,
            server_id,
        }
    }

    /// LWW update: only applies if timestamp is newer than the existing entry.
    pub fn update(&self, entry: PresenceEntry) -> bool {
        let user_devices = self
            .entries
            .entry(entry.user_id.clone())
            .or_insert_with(|| DashMap::with_capacity(4));

        let should_update = match user_devices.get(&entry.device_id) {
            Some(existing) => entry.timestamp_ms > existing.timestamp_ms,
            None => true,
        };

        if should_update {
            user_devices.insert(entry.device_id.clone(), entry);
        }
        should_update
    }

    /// Effective presence for a user (highest priority across all devices).
    /// Priority: Typing > Online > DND > Away > Offline
    pub fn get_user_status(&self, user_id: &str) -> Option<PresenceStatus> {
        let now_ms = now_millis();
        self.entries.get(user_id).map(|devices| {
            let mut best = PresenceStatus::Offline;
            for entry in devices.iter() {
                if now_ms.saturating_sub(entry.timestamp_ms) > self.heartbeat_timeout_ms {
                    continue;
                }
                if status_priority(entry.status) > status_priority(best) {
                    best = entry.status;
                }
            }
            best
        })
    }

    /// Bulk presence lookup for a list of user IDs.
    pub fn get_bulk_status(&self, user_ids: &[String]) -> Vec<(String, PresenceStatus)> {
        user_ids
            .iter()
            .filter_map(|uid| {
                self.get_user_status(uid)
                    .map(|status| (uid.clone(), status))
            })
            .collect()
    }

    /// Evict stale entries. Returns the number of entries evicted.
    pub fn evict_stale(&self) -> usize {
        let now_ms = now_millis();
        let mut evicted = 0;

        let user_ids: Vec<String> = self.entries.iter().map(|e| e.key().clone()).collect();

        for user_id in user_ids {
            if let Some(devices) = self.entries.get(&user_id) {
                let stale: Vec<String> = devices
                    .iter()
                    .filter(|e| now_ms.saturating_sub(e.timestamp_ms) > self.heartbeat_timeout_ms)
                    .map(|e| e.key().clone())
                    .collect();

                for device_id in &stale {
                    devices.remove(device_id);
                    evicted += 1;
                }

                if devices.is_empty() {
                    drop(devices);
                    self.entries.remove(&user_id);
                }
            }
        }
        evicted
    }

    pub fn user_count(&self) -> usize {
        self.entries.len()
    }

    pub fn online_count(&self) -> usize {
        let now_ms = now_millis();
        self.entries
            .iter()
            .filter(|e| {
                e.value().iter().any(|d| {
                    d.status != PresenceStatus::Offline
                        && now_ms.saturating_sub(d.timestamp_ms) <= self.heartbeat_timeout_ms
                })
            })
            .count()
    }
}

fn status_priority(status: PresenceStatus) -> u8 {
    match status {
        PresenceStatus::Offline => 0,
        PresenceStatus::Away => 1,
        PresenceStatus::Dnd => 2,
        PresenceStatus::Online => 3,
        PresenceStatus::Typing => 4,
    }
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// === HTTP API ===

#[derive(Clone)]
struct AppState {
    store: Arc<PresenceStore>,
    nats: Option<NatsClient>,
    redis: Option<MultiplexedConnection>,
    server_id: String,
    metrics_handle: PrometheusHandle,
}

#[derive(Deserialize)]
struct PresenceUpdateRequest {
    user_id: String,
    device_id: String,
    status: PresenceStatus,
}

#[derive(Serialize)]
struct PresenceResponse {
    user_id: String,
    status: PresenceStatus,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    service: &'static str,
    server_id: String,
    users_tracked: usize,
    online_count: usize,
    nats: bool,
    redis: bool,
}

async fn update_presence(
    State(state): State<AppState>,
    Json(req): Json<PresenceUpdateRequest>,
) -> Json<serde_json::Value> {
    let entry = PresenceEntry {
        user_id: req.user_id,
        device_id: req.device_id,
        status: req.status,
        timestamp_ms: now_millis(),
        server_id: state.server_id.clone(),
    };

    let applied = state.store.update(entry.clone());

    if applied {
        metrics::counter!("presence_updates_total").increment(1);

        // Cross-pod gossip — best-effort, non-blocking.
        if let Some(ref nats) = state.nats {
            if let Ok(data) = serde_json::to_vec(&entry) {
                let subject = format!("presence.update.{}", entry.user_id);
                if let Err(e) = nats.publish(subject, data.into()).await {
                    warn!(error = %e, "nats presence publish failed");
                }
            }
        }

        // Redis TTL persistence — async, fire-and-forget.
        if let Some(mut rdb) = state.redis.clone() {
            if let Ok(data) = serde_json::to_string(&entry) {
                let key = format!("presence:user:{}", entry.user_id);
                let res: redis::RedisResult<()> = rdb.set_ex(&key, data, 90u64).await;
                if let Err(e) = res {
                    warn!(error = %e, "redis presence write failed");
                }
            }
        }
    }

    Json(serde_json::json!({ "applied": applied }))
}

async fn get_presence(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
) -> Json<PresenceResponse> {
    let status = state
        .store
        .get_user_status(&user_id)
        .unwrap_or(PresenceStatus::Offline);
    Json(PresenceResponse { user_id, status })
}

#[derive(Deserialize)]
struct BulkRequest {
    user_ids: Vec<String>,
}

async fn get_bulk_presence(
    State(state): State<AppState>,
    Json(req): Json<BulkRequest>,
) -> Json<Vec<PresenceResponse>> {
    let results = state.store.get_bulk_status(&req.user_ids);
    Json(
        results
            .into_iter()
            .map(|(user_id, status)| PresenceResponse { user_id, status })
            .collect(),
    )
}

async fn health(State(state): State<AppState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        service: "presence-service",
        server_id: state.server_id.clone(),
        users_tracked: state.store.user_count(),
        online_count: state.store.online_count(),
        nats: state.nats.is_some(),
        redis: state.redis.is_some(),
    })
}

async fn metrics_endpoint(State(state): State<AppState>) -> String {
    state.metrics_handle.render()
}

// === Background tasks ===

/// Subscribe to presence.update.> and LWW-merge updates from other pods.
/// Skips entries originating from this server to prevent echo loops.
async fn run_nats_subscription(client: NatsClient, store: Arc<PresenceStore>, server_id: String) {
    let mut sub = match client.subscribe("presence.update.>").await {
        Ok(s) => s,
        Err(e) => {
            error!(error = %e, "failed to subscribe to presence.update.>");
            return;
        }
    };
    info!("NATS presence subscription active");

    while let Some(msg) = sub.next().await {
        match serde_json::from_slice::<PresenceEntry>(&msg.payload) {
            Ok(entry) if entry.server_id != server_id => {
                store.update(entry);
            }
            Ok(_) => {} // Echo from ourselves — ignore.
            Err(e) => warn!(error = %e, "invalid presence gossip payload"),
        }
    }
}

/// Scan Redis for presence:user:* keys and load them into the in-memory store.
async fn load_from_redis(store: &Arc<PresenceStore>, rdb: &mut MultiplexedConnection) -> usize {
    let mut cursor: u64 = 0;
    let mut restored = 0usize;

    loop {
        let result: redis::RedisResult<(u64, Vec<String>)> = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg("presence:user:*")
            .arg("COUNT")
            .arg(200u64)
            .query_async(rdb)
            .await;

        match result {
            Err(e) => {
                error!(error = %e, "redis SCAN failed during presence restore");
                break;
            }
            Ok((next, keys)) => {
                for key in keys {
                    if let Ok(data) = rdb.get::<&str, String>(key.as_str()).await {
                        if let Ok(entry) = serde_json::from_str::<PresenceEntry>(&data) {
                            if store.update(entry) {
                                restored += 1;
                            }
                        }
                    }
                }
                cursor = next;
                if cursor == 0 {
                    break;
                }
            }
        }
    }
    restored
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("presence_service=info".parse().unwrap()),
        )
        .json()
        .init();

    let server_id =
        std::env::var("SERVER_ID").unwrap_or_else(|_| "presence-0".to_string());
    let port: u16 = std::env::var("HTTP_PORT")
        .unwrap_or_else(|_| "8082".to_string())
        .parse()
        .unwrap_or(8082);
    let nats_url =
        std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_string());
    let redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379".to_string());

    info!(server_id = %server_id, port, "starting presence service");

    // ── Metrics ───────────────────────────────────────────────────────────────
    let metrics_handle = PrometheusBuilder::new()
        .install_recorder()
        .expect("failed to install prometheus recorder");

    // ── NATS ──────────────────────────────────────────────────────────────────
    let nats: Option<NatsClient> = match async_nats::connect(&nats_url).await {
        Ok(c) => {
            info!("nats connected");
            Some(c)
        }
        Err(e) => {
            warn!(error = %e, "nats unavailable — cross-pod sync disabled");
            None
        }
    };

    // ── Redis ─────────────────────────────────────────────────────────────────
    let redis: Option<MultiplexedConnection> = match redis::Client::open(redis_url.as_str()) {
        Ok(client) => match client.get_multiplexed_async_connection().await {
            Ok(mgr) => {
                info!("redis connected");
                Some(mgr)
            }
            Err(e) => {
                warn!(error = %e, "redis unavailable — presence will not persist across restarts");
                None
            }
        },
        Err(e) => {
            warn!(error = %e, "invalid redis url");
            None
        }
    };

    // ── In-memory store ───────────────────────────────────────────────────────
    let store = Arc::new(PresenceStore::new(
        server_id.clone(),
        Duration::from_secs(90),
    ));

    // Restore state from Redis before accepting traffic.
    if let Some(mut rdb) = redis.clone() {
        info!("restoring presence state from redis");
        let restored = load_from_redis(&store, &mut rdb).await;
        info!(restored, "presence state restored");
    }

    // ── NATS cross-pod subscription ───────────────────────────────────────────
    if let Some(ref nats_client) = nats {
        let sub_client = nats_client.clone();
        let sub_store = store.clone();
        let sub_server_id = server_id.clone();
        tokio::spawn(async move {
            run_nats_subscription(sub_client, sub_store, sub_server_id).await;
        });
    }

    // ── Periodic eviction + metrics update ────────────────────────────────────
    let cleanup_store = store.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        loop {
            interval.tick().await;
            let evicted = cleanup_store.evict_stale();
            if evicted > 0 {
                info!(evicted, "evicted stale presence entries");
            }
            metrics::gauge!("presence_online_users")
                .set(cleanup_store.online_count() as f64);
            metrics::gauge!("presence_users_tracked")
                .set(cleanup_store.user_count() as f64);
        }
    });

    // ── HTTP server ───────────────────────────────────────────────────────────
    let state = AppState {
        store,
        nats,
        redis,
        server_id: server_id.clone(),
        metrics_handle,
    };

    let app = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics_endpoint))
        .route("/presence/:user_id", get(get_presence))
        .route("/presence", post(update_presence))
        .route("/presence/bulk", post(get_bulk_presence))
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    info!(%addr, %server_id, "presence service started");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
