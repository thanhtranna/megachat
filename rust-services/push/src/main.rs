use async_nats::jetstream::{self, consumer::pull};
use axum::{extract::State, routing::get, Json, Router};
use futures::StreamExt;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::mpsc;
use tracing::{error, info, warn};

/// Fan-out strategy determined by room size.
///
/// For 500K RPS with rooms of varying sizes:
/// - Small rooms (≤50 members):   Direct — one task per gateway pod
/// - Large channels (50–10K):     Batched — chunks of 50, parallel dispatch
/// - Mega channels (>10K):        Tiered — single broadcast to deliver.room.{id},
///                                every gateway filters to its local connections
#[derive(Debug, Clone, Copy)]
enum FanoutStrategy {
    Direct,
    Batched,
    Tiered,
}

/// PushEnvelope consumed from NATS push.deliver.> (published by chat-service).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PushEnvelope {
    message_id: String,
    room_id: String,
    sender_id: String,
    content: serde_json::Value,
    recipient_gateway_ids: Vec<String>,
    priority: DeliveryPriority,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum DeliveryPriority {
    Normal,
    High,   // @mentions, DMs
    Urgent, // System alerts
}

struct DeliveryTask {
    envelope: PushEnvelope,
    /// "broadcast" → deliver.room.{room_id};  anything else → deliver.gateway.{id}
    target_gateway: String,
}

/// Worker pool that publishes delivery messages to gateway pods via NATS.
struct DeliveryEngine {
    worker_count: usize,
    tx: mpsc::Sender<DeliveryTask>,
    nats: Option<async_nats::Client>,
    delivered: AtomicU64,
    failed: AtomicU64,
    in_flight: AtomicU64,
}

impl DeliveryEngine {
    fn new(worker_count: usize, nats: Option<async_nats::Client>) -> Arc<Self> {
        let (tx, rx) = mpsc::channel::<DeliveryTask>(100_000);
        let engine = Arc::new(Self {
            worker_count,
            tx,
            nats,
            delivered: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
        });

        let rx = Arc::new(tokio::sync::Mutex::new(rx));
        for worker_id in 0..worker_count {
            let rx = rx.clone();
            let engine = engine.clone();
            tokio::spawn(async move {
                loop {
                    let task = {
                        let mut rx = rx.lock().await;
                        rx.recv().await
                    };
                    match task {
                        Some(task) => {
                            engine.in_flight.fetch_add(1, Ordering::Relaxed);
                            engine.process_delivery(worker_id, task).await;
                            engine.in_flight.fetch_sub(1, Ordering::Relaxed);
                        }
                        None => break,
                    }
                }
            });
        }

        engine
    }

    /// Dispatch envelope using the fan-out strategy appropriate for the room size.
    async fn submit(&self, envelope: PushEnvelope) -> Result<(), &'static str> {
        let n = envelope.recipient_gateway_ids.len();
        metrics::histogram!("push_fanout_size").record(n as f64);

        let strategy = match n {
            0..=50 => FanoutStrategy::Direct,
            51..=10_000 => FanoutStrategy::Batched,
            _ => FanoutStrategy::Tiered,
        };

        match strategy {
            FanoutStrategy::Direct => {
                for gw in &envelope.recipient_gateway_ids {
                    let task = DeliveryTask {
                        envelope: envelope.clone(),
                        target_gateway: gw.clone(),
                    };
                    if self.tx.send(task).await.is_err() {
                        self.failed.fetch_add(1, Ordering::Relaxed);
                        return Err("delivery queue full");
                    }
                }
            }
            FanoutStrategy::Batched => {
                for chunk in envelope.recipient_gateway_ids.chunks(50) {
                    let mut batch = envelope.clone();
                    batch.recipient_gateway_ids = chunk.to_vec();
                    let task = DeliveryTask {
                        envelope: batch,
                        target_gateway: "broadcast".to_string(),
                    };
                    if self.tx.send(task).await.is_err() {
                        self.failed.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            FanoutStrategy::Tiered => {
                // One broadcast covers all gateways; each pod filters to its local users.
                info!(
                    room_id = %envelope.room_id,
                    recipients = n,
                    "tiered fanout — single room broadcast"
                );
                let task = DeliveryTask {
                    envelope,
                    target_gateway: "broadcast".to_string(),
                };
                if self.tx.send(task).await.is_err() {
                    self.failed.fetch_add(1, Ordering::Relaxed);
                    return Err("delivery queue full");
                }
            }
        }

        Ok(())
    }

    /// Publish a delivery task to the appropriate NATS subject.
    ///
    /// Subjects:
    ///   deliver.gateway.{id}  — targeted delivery to a specific gateway pod
    ///   deliver.room.{id}     — broadcast; every gateway filters its local connections
    async fn process_delivery(&self, _worker_id: usize, task: DeliveryTask) {
        let Some(ref nc) = self.nats else {
            // No NATS configured — count as delivered (e.g. tests / local dev).
            self.delivered.fetch_add(1, Ordering::Relaxed);
            return;
        };

        let subject = if task.target_gateway == "broadcast" {
            format!("deliver.room.{}", task.envelope.room_id)
        } else {
            format!("deliver.gateway.{}", task.target_gateway)
        };

        match serde_json::to_vec(&task.envelope) {
            Ok(data) => {
                if let Err(e) = nc.publish(subject, data.into()).await {
                    error!(
                        error = %e,
                        msg_id = %task.envelope.message_id,
                        "NATS gateway delivery failed"
                    );
                    self.failed.fetch_add(1, Ordering::Relaxed);
                    metrics::counter!("push_delivery_errors_total").increment(1);
                    return;
                }
            }
            Err(e) => {
                error!(error = %e, "envelope serialization failed");
                self.failed.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }

        self.delivered.fetch_add(1, Ordering::Relaxed);
        metrics::counter!("push_messages_delivered_total").increment(1);
    }

    fn stats(&self) -> EngineStats {
        EngineStats {
            delivered: self.delivered.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            in_flight: self.in_flight.load(Ordering::Relaxed),
            worker_count: self.worker_count,
            queue_len: self.tx.max_capacity() - self.tx.capacity(),
        }
    }
}

#[derive(Serialize)]
struct EngineStats {
    delivered: u64,
    failed: u64,
    in_flight: u64,
    worker_count: usize,
    queue_len: usize,
}

// === HTTP API ===

#[derive(Clone)]
struct AppState {
    engine: Arc<DeliveryEngine>,
    nats_ok: bool,
    metrics_handle: PrometheusHandle,
}

async fn health(State(state): State<AppState>) -> Json<serde_json::Value> {
    let stats = state.engine.stats();
    Json(serde_json::json!({
        "status": "ok",
        "service": "push-service",
        "nats": state.nats_ok,
        "stats": stats,
    }))
}

async fn submit_push(
    State(state): State<AppState>,
    Json(envelope): Json<PushEnvelope>,
) -> Json<serde_json::Value> {
    match state.engine.submit(envelope).await {
        Ok(_) => Json(serde_json::json!({ "accepted": true })),
        Err(e) => Json(serde_json::json!({ "accepted": false, "error": e })),
    }
}

async fn metrics_endpoint(State(state): State<AppState>) -> String {
    state.metrics_handle.render()
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("push_service=info".parse().unwrap()),
        )
        .json()
        .init();

    let port: u16 = std::env::var("HTTP_PORT")
        .unwrap_or_else(|_| "8083".to_string())
        .parse()
        .unwrap_or(8083);
    let worker_count: usize = std::env::var("PUSH_WORKERS")
        .unwrap_or_else(|_| "64".to_string())
        .parse()
        .unwrap_or(64);
    let nats_url =
        std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_string());

    // ── Metrics ───────────────────────────────────────────────────────────────
    let metrics_handle = PrometheusBuilder::new()
        .install_recorder()
        .expect("failed to install prometheus recorder");

    // ── NATS ──────────────────────────────────────────────────────────────────
    let nats: Option<async_nats::Client> = match async_nats::connect(&nats_url).await {
        Ok(c) => {
            info!("nats connected");
            Some(c)
        }
        Err(e) => {
            warn!(error = %e, "nats unavailable — delivery disabled");
            None
        }
    };
    let nats_ok = nats.is_some();

    // ── Delivery engine ───────────────────────────────────────────────────────
    let engine = DeliveryEngine::new(worker_count, nats.clone());
    info!(worker_count, "push delivery engine initialized");

    // ── NATS JetStream consumer ───────────────────────────────────────────────
    if let Some(ref nc) = nats {
        let js = jetstream::new(nc.clone());

        // Ensure PUSH stream exists (chat-service creates it; CreateOrUpdate is idempotent).
        match js
            .get_or_create_stream(jetstream::stream::Config {
                name: "PUSH".to_string(),
                subjects: vec!["push.deliver.>".to_string()],
                storage: jetstream::stream::StorageType::Memory,
                retention: jetstream::stream::RetentionPolicy::WorkQueue,
                max_age: Duration::from_secs(300),
                num_replicas: 1,
                ..Default::default()
            })
            .await
        {
            Ok(_) => info!("PUSH stream ready"),
            Err(e) => warn!(error = %e, "PUSH stream init failed"),
        }

        // Durable pull consumer — load-balanced across push-service pods.
        let consumer_result = js
            .get_stream("PUSH")
            .await
            .ok()
            .map(|stream| async move {
                stream
                    .get_or_create_consumer(
                        "push-service",
                        pull::Config {
                            durable_name: Some("push-service".to_string()),
                            ack_policy: jetstream::consumer::AckPolicy::Explicit,
                            max_deliver: 3,
                            ack_wait: Duration::from_secs(30),
                            max_ack_pending: 5000,
                            ..Default::default()
                        },
                    )
                    .await
            });

        if let Some(fut) = consumer_result {
            match fut.await {
                Ok(consumer) => {
                    let engine_clone = engine.clone();
                    tokio::spawn(async move {
                        run_consumer(consumer, engine_clone).await;
                    });
                    info!("NATS JetStream push consumer started");
                }
                Err(e) => error!(error = %e, "failed to create NATS push consumer"),
            }
        }
    }

    // ── HTTP server ───────────────────────────────────────────────────────────
    let state = AppState {
        engine,
        nats_ok,
        metrics_handle,
    };

    let app = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics_endpoint))
        .route("/push", axum::routing::post(submit_push))
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    info!(%addr, "push service started");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

/// Drain the JetStream pull consumer and feed envelopes into the delivery engine.
async fn run_consumer(
    consumer: jetstream::consumer::Consumer<pull::Config>,
    engine: Arc<DeliveryEngine>,
) {
    let mut messages = match consumer.messages().await {
        Ok(m) => m,
        Err(e) => {
            error!(error = %e, "failed to start NATS push consumer stream");
            return;
        }
    };

    while let Some(result) = messages.next().await {
        match result {
            Ok(msg) => {
                metrics::counter!("push_messages_received_total").increment(1);

                match serde_json::from_slice::<PushEnvelope>(&msg.payload) {
                    Ok(envelope) => {
                        if engine.submit(envelope).await.is_err() {
                            warn!("delivery queue full — nacking message");
                            let _ = msg.ack_with(jetstream::AckKind::Nak(Some(
                                Duration::from_millis(100),
                            )))
                            .await;
                            continue;
                        }
                        let _ = msg.ack().await;
                    }
                    Err(e) => {
                        warn!(error = %e, "invalid push envelope — terminating message");
                        let _ = msg.ack_with(jetstream::AckKind::Term).await;
                    }
                }
            }
            Err(e) => error!(error = %e, "NATS consumer error"),
        }
    }
}
