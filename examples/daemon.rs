//! # Projection Daemon — Background Runner with Backoff and Clean Shutdown
//!
//! Demonstrates running multiple projections concurrently using
//! [`ProjectionDaemon`].  Each projection runs in its own Tokio task with
//! independent adaptive backoff.  All tasks share one [`CancellationToken`]
//! so a single Ctrl+C stops everything cleanly.
//!
//! Run with:
//! ```sh
//! cargo run --example daemon --features sqlite
//! ```
//! Press Ctrl+C to stop.

use async_trait::async_trait;
use eventually::event::Envelope;
use eventually::event::store::Appender;
use eventually::message::Message;
use eventually::version;
use eventually_any::event::Store;
use eventually_projection::{
    BackoffConfig, InMemoryCheckpoint, ProjectionDaemon, ProjectionRunner, ProjectionSource,
    Projector, RawEvent, SqlCheckpoint,
};
use serde::{Deserialize, Serialize};
use sqlx::any::install_default_drivers;
use std::sync::{Arc, Mutex};
use std::time::Duration;
// ── Domain events ─────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ShopEvent {
    OrderPlaced { total_cents: u64 },
    OrderCancelled,
    ItemViewed { sku: String },
}

impl Message for ShopEvent {
    fn name(&self) -> &'static str {
        match self {
            ShopEvent::OrderPlaced { .. } => "OrderPlaced",
            ShopEvent::OrderCancelled => "OrderCancelled",
            ShopEvent::ItemViewed { .. } => "ItemViewed",
        }
    }
}

// ── Projection A: revenue counter ─────────────────────────────────────────

#[derive(Debug, Default)]
struct RevenueState {
    total_cents: u64,
    order_count: u64,
}

/// Tracks total revenue — only cares about OrderPlaced events.
struct RevenueProjector {
    state: Arc<Mutex<RevenueState>>,
}

#[async_trait]
impl Projector for RevenueProjector {
    type Error = serde_json::Error;

    async fn handle(&mut self, event: RawEvent) -> Result<(), Self::Error> {
        if event.event_type == "OrderPlaced" {
            let v: serde_json::Value = serde_json::from_slice(&event.payload_bytes)?;
            if let Some(cents) = v
                .get("OrderPlaced")
                .and_then(|o| o.get("total_cents"))
                .and_then(|c| c.as_u64())
            {
                let mut s = self.state.lock().unwrap();
                s.total_cents += cents;
                s.order_count += 1;
                println!(
                    "[revenue]  order #{} — +{:.2} €  total: {:.2} €",
                    s.order_count,
                    cents as f64 / 100.0,
                    s.total_cents as f64 / 100.0,
                );
            }
        }
        Ok(())
    }
}

// ── Projection B: cancellation rate ───────────────────────────────────────

struct CancellationProjector {
    placed: u64,
    cancelled: u64,
}

#[async_trait]
impl Projector for CancellationProjector {
    type Error = serde_json::Error;

    async fn handle(&mut self, event: RawEvent) -> Result<(), Self::Error> {
        match event.event_type.as_str() {
            "OrderPlaced" => self.placed += 1,
            "OrderCancelled" => {
                self.cancelled += 1;
                let rate = self.cancelled as f64 / self.placed.max(1) as f64 * 100.0;
                println!(
                    "[cancel]   {}/{} orders cancelled ({:.1}%)",
                    self.cancelled, self.placed, rate
                );
            }
            _ => {}
        }
        Ok(())
    }
}

// ── Main ──────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();

    install_default_drivers();

    let pool = sqlx::any::AnyPoolOptions::new()
        .max_connections(4)
        .connect("sqlite:file:daemon_example?mode=memory&cache=shared")
        .await?;

    // Bootstrap schemas.
    eventually_any::run_migrations(&pool)
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;

    let runner_template = ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams).await;
    runner_template.run_migrations().await?;

    // Shared state so main() can print final totals after shutdown.
    let revenue_state = Arc::new(Mutex::new(RevenueState::default()));

    // ── Build the daemon ──────────────────────────────────────────────────

    let mut daemon = ProjectionDaemon::new();

    // Projection A: revenue — aggressive polling (low latency matters).
    daemon.register_with_config(
        ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams)
            .await
            .with_batch_size(100),
        RevenueProjector {
            state: Arc::clone(&revenue_state),
        },
        SqlCheckpoint::new(pool.clone(), "revenue_projection").await?,
        BackoffConfig {
            min_idle: Duration::from_millis(50),
            max_idle: Duration::from_millis(1_000),
            ..BackoffConfig::default()
        },
    );

    // Projection B: cancellation rate — relaxed polling (analytics, not latency-sensitive).
    daemon.register_with_config(
        ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams)
            .await
            .with_batch_size(256),
        CancellationProjector {
            placed: 0,
            cancelled: 0,
        },
        InMemoryCheckpoint::new(), // ephemeral — resets on restart
        BackoffConfig {
            min_idle: Duration::from_millis(500),
            max_idle: Duration::from_millis(5_000),
            ..BackoffConfig::default()
        },
    );

    // ── Wire Ctrl+C to the daemon's cancellation token ────────────────────

    let token = daemon.cancellation_token();
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        println!("\n[shutdown] Ctrl+C received — stopping daemon…");
        token.cancel();
    });

    // ── Write some test events in a background task ───────────────────────
    //
    // In production this is your normal command handlers doing their work.
    // Here we simulate a trickle of events so you can see the projections
    // pick them up.

    let pool_writer = pool.clone();
    let cancel = daemon.cancellation_token();
    tokio::spawn(async move {
        let store: Store<String, ShopEvent, _> =
            Store::new(pool_writer, eventually::serde::Json::<ShopEvent>::default())
                .await
                .unwrap();

        let mut order_num = 0u64;
        let events = [
            ShopEvent::OrderPlaced { total_cents: 4999 },
            ShopEvent::OrderPlaced { total_cents: 1299 },
            ShopEvent::OrderCancelled,
            ShopEvent::OrderPlaced { total_cents: 8900 },
            ShopEvent::ItemViewed {
                sku: "WIDGET-A".into(),
            },
            ShopEvent::OrderPlaced { total_cents: 200 },
            ShopEvent::OrderCancelled,
        ];

        for event in &events {
            if cancel.is_cancelled() {
                break;
            }
            order_num += 1;
            let stream = format!("order-{order_num}");
            store
                .append(
                    stream,
                    version::Check::MustBe(0),
                    vec![Envelope::from(event.clone())],
                )
                .await
                .ok();
            tokio::time::sleep(Duration::from_millis(300)).await;
        }

        println!("[writer]   all test events written — press Ctrl+C to stop");
    });

    // ── Run until cancelled ───────────────────────────────────────────────

    daemon.run_until_cancelled().await;

    let final_state = revenue_state.lock().unwrap();
    println!(
        "\n[final]    {} orders, {:.2} € total revenue",
        final_state.order_count,
        final_state.total_cents as f64 / 100.0,
    );

    Ok(())
}
