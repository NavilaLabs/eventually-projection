//! # Order Dashboard — Cross-Aggregate Projection Example
//!
//! Demonstrates `eventually-projection` building a live read model from two
//! aggregate types (`Order` and `Customer`) stored in the same `eventually-any`
//! event store.
//!
//! Topics covered:
//! - Defining a [`Projector`] that handles multiple event types.
//! - Using [`SqlCheckpoint`] for durable position tracking.
//! - Using [`InMemoryCheckpoint`] for ephemeral / test use.
//! - [`ProjectionRunner::run_until_caught_up`] for initial build.
//! - Incremental catch-up after new events are appended.
//! - How the projection survives a process restart (checkpoint reload).
//! - [`ProjectionSource::Stream`] for a single-aggregate projection.
//!
//! Run with:
//! ```sh
//! cargo run --example order_dashboard \
//!   --features "sqlite" \
//!   --manifest-path eventually-projection/Cargo.toml
//! ```

use std::collections::HashMap;

use async_trait::async_trait;
use eventually::event::Envelope;
use eventually::event::store::Appender;
use eventually::message::Message;
use eventually::version;
use eventually_any::event::Store;
use eventually_projection::{
    Checkpoint, InMemoryCheckpoint, ProjectionRunner, ProjectionSource, Projector, RawEvent,
    SqlCheckpoint,
};
use serde::{Deserialize, Serialize};
use sqlx::any::install_default_drivers;

// ── Domain events ─────────────────────────────────────────────────────────
// No custom serde attributes — eventually::serde::Json serialises enums as
// {"VariantName":{...}} by default (externally tagged), which is what the
// projector parses below.

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OrderEvent {
    Placed {
        customer_id: String,
        total_cents: u64,
    },
    Shipped {
        tracking: String,
    },
    Delivered,
    Cancelled,
}

impl Message for OrderEvent {
    fn name(&self) -> &'static str {
        match self {
            OrderEvent::Placed { .. } => "OrderPlaced",
            OrderEvent::Shipped { .. } => "OrderShipped",
            OrderEvent::Delivered => "OrderDelivered",
            OrderEvent::Cancelled => "OrderCancelled",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CustomerEvent {
    Registered { name: String, email: String },
    EmailChanged { new_email: String },
}

impl Message for CustomerEvent {
    fn name(&self) -> &'static str {
        match self {
            CustomerEvent::Registered { .. } => "CustomerRegistered",
            CustomerEvent::EmailChanged { .. } => "CustomerEmailChanged",
        }
    }
}

// ── Read model ────────────────────────────────────────────────────────────

/// An in-memory dashboard built from all event streams.
#[derive(Debug, Default)]
pub struct Dashboard {
    pub orders_placed: u64,
    pub orders_delivered: u64,
    pub orders_cancelled: u64,
    pub revenue_cents: u64,
    pub customers: HashMap<String, String>, // stream_id → name
}

// ── Projector ─────────────────────────────────────────────────────────────

pub struct DashboardProjector {
    pub dashboard: Dashboard,
}

#[async_trait]
impl Projector for DashboardProjector {
    type Error = serde_json::Error;

    async fn handle(&mut self, event: RawEvent) -> Result<(), Self::Error> {
        // eventually::serde::Json serialises enums as {"VariantName":{fields}}
        // (serde's default "externally tagged" representation).
        // We match on event_type (from Message::name()) for the dispatch, then
        // parse the variant's inner object from the payload.
        match event.event_type.as_str() {
            "OrderPlaced" => {
                #[derive(Deserialize)]
                struct Placed {
                    total_cents: u64,
                }
                let p: serde_json::Value = serde_json::from_slice(&event.payload_bytes)?;
                if let Some(inner) = p.get("Placed") {
                    let placed: Placed = serde_json::from_value(inner.clone())?;
                    self.dashboard.orders_placed += 1;
                    self.dashboard.revenue_cents += placed.total_cents;
                }
            }
            "OrderDelivered" => {
                self.dashboard.orders_delivered += 1;
            }
            "OrderCancelled" => {
                self.dashboard.orders_cancelled += 1;
            }
            "CustomerRegistered" => {
                #[derive(Deserialize)]
                struct Registered {
                    name: String,
                }
                let p: serde_json::Value = serde_json::from_slice(&event.payload_bytes)?;
                if let Some(inner) = p.get("Registered") {
                    let reg: Registered = serde_json::from_value(inner.clone())?;
                    self.dashboard.customers.insert(event.stream_id, reg.name);
                }
            }
            _ => {}
        }
        Ok(())
    }
}

// ── Main ──────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    install_default_drivers();

    let pool = sqlx::any::AnyPoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;

    // ── 1. Run eventually-any migrations first ────────────────────────────
    eventually_any::run_migrations(&pool)
        .await
        .map_err(|e| anyhow::anyhow!("eventually-any migrations: {e}"))?;

    // ── 2. Run projection migrations (adds global_position column) ─────────
    let runner = ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams)
        .await
        .with_batch_size(50);
    runner.run_migrations().await?;

    // ── 3. Append some events ─────────────────────────────────────────────
    let order_store = Store::new(
        pool.clone(),
        eventually::serde::Json::<OrderEvent>::default(),
    )
    .await?;
    let customer_store = Store::new(
        pool.clone(),
        eventually::serde::Json::<CustomerEvent>::default(),
    )
    .await?;

    println!("📝  Appending events…");

    customer_store
        .append(
            "customer-1".to_string(),
            version::Check::MustBe(0),
            vec![Envelope::from(CustomerEvent::Registered {
                name: "Alice".into(),
                email: "alice@example.com".into(),
            })],
        )
        .await?;

    order_store
        .append(
            "order-1".to_string(),
            version::Check::MustBe(0),
            vec![
                Envelope::from(OrderEvent::Placed {
                    customer_id: "customer-1".into(),
                    total_cents: 4999,
                }),
                Envelope::from(OrderEvent::Shipped {
                    tracking: "1Z123".into(),
                }),
                Envelope::from(OrderEvent::Delivered),
            ],
        )
        .await?;

    order_store
        .append(
            "order-2".to_string(),
            version::Check::MustBe(0),
            vec![
                Envelope::from(OrderEvent::Placed {
                    customer_id: "customer-1".into(),
                    total_cents: 1299,
                }),
                Envelope::from(OrderEvent::Cancelled),
            ],
        )
        .await?;

    customer_store
        .append(
            "customer-2".to_string(),
            version::Check::MustBe(0),
            vec![Envelope::from(CustomerEvent::Registered {
                name: "Bob".into(),
                email: "bob@example.com".into(),
            })],
        )
        .await?;

    println!("    6 events appended across 4 streams\n");

    // ── 4. Build the projection from scratch (InMemory checkpoint) ─────────
    println!("📊  Building dashboard projection (in-memory checkpoint)…");

    let mut projector = DashboardProjector {
        dashboard: Dashboard::default(),
    };
    let mut checkpoint = InMemoryCheckpoint::new();

    let processed = runner
        .run_until_caught_up(&mut projector, &mut checkpoint)
        .await?;

    println!(
        "    processed {processed} events, checkpoint now at {}",
        checkpoint.current()
    );
    print_dashboard(&projector.dashboard);

    assert_eq!(projector.dashboard.orders_placed, 2);
    assert_eq!(projector.dashboard.orders_delivered, 1);
    assert_eq!(projector.dashboard.orders_cancelled, 1);
    assert_eq!(projector.dashboard.revenue_cents, 6298);
    assert_eq!(projector.dashboard.customers.len(), 2);

    // ── 5. Incremental catch-up after new events ───────────────────────────
    println!("\n📝  Appending 1 more order…");
    order_store
        .append(
            "order-3".to_string(),
            version::Check::MustBe(0),
            vec![Envelope::from(OrderEvent::Placed {
                customer_id: "customer-2".into(),
                total_cents: 9900,
            })],
        )
        .await?;

    // Checkpoint is still at the old position — only the new event is processed.
    let incremental = runner
        .run_until_caught_up(&mut projector, &mut checkpoint)
        .await?;
    println!("    processed {incremental} new event(s)");

    assert_eq!(projector.dashboard.orders_placed, 3);
    assert_eq!(projector.dashboard.revenue_cents, 16198, "6298 + 9900");
    println!(
        "    revenue after: {:.2} €  ✅",
        projector.dashboard.revenue_cents as f64 / 100.0
    );

    // ── 6. Durable checkpoint (SQL) + simulated restart ───────────────────
    println!("\n💾  Demonstrating SQL checkpoint (survives process restart)…");

    let mut sql_checkpoint = SqlCheckpoint::new(pool.clone(), "dashboard_projection").await?;
    let mut fresh_projector = DashboardProjector {
        dashboard: Dashboard::default(),
    };

    // Simulate "process restart": fresh projector, checkpoint at 0 → full replay.
    let full_replay = runner
        .run_until_caught_up(&mut fresh_projector, &mut sql_checkpoint)
        .await?;
    println!(
        "    full replay processed {full_replay} events, checkpoint at {}",
        sql_checkpoint.load().await?
    );

    // Second run: nothing to process (caught up).
    let second_run = runner
        .run_until_caught_up(&mut fresh_projector, &mut sql_checkpoint)
        .await?;
    assert_eq!(second_run, 0, "should be caught up");
    println!("    second run: {second_run} events (caught up ✅)");

    print_dashboard(&fresh_projector.dashboard);

    // ── 7. Single-stream projection ───────────────────────────────────────
    println!("\n🔍  Single-stream projection for order-1…");

    let stream_runner = ProjectionRunner::new(
        pool.clone(),
        ProjectionSource::Stream("order-1".to_string()),
    )
    .await;
    stream_runner.run_migrations().await?;

    let mut order1_projector = OrderStatusProjector::default();
    let mut order1_checkpoint = InMemoryCheckpoint::new();

    stream_runner
        .run_until_caught_up(&mut order1_projector, &mut order1_checkpoint)
        .await?;

    println!("    order-1 status: {}", order1_projector.status);
    assert_eq!(order1_projector.status, "delivered");
    println!("    ✅");

    println!("\n🎉  All assertions passed.");
    Ok(())
}

// ── Single-stream projector ───────────────────────────────────────────────

#[derive(Debug, Default)]
pub struct OrderStatusProjector {
    pub status: String,
}

#[async_trait]
impl Projector for OrderStatusProjector {
    type Error = serde_json::Error;

    async fn handle(&mut self, event: RawEvent) -> Result<(), Self::Error> {
        self.status = match event.event_type.as_str() {
            "OrderPlaced" => "placed".into(),
            "OrderShipped" => "shipped".into(),
            "OrderDelivered" => "delivered".into(),
            "OrderCancelled" => "cancelled".into(),
            _ => self.status.clone(),
        };
        Ok(())
    }
}

fn print_dashboard(d: &Dashboard) {
    println!("    ┌─────────────────────────────────");
    println!("    │  orders placed:    {}", d.orders_placed);
    println!("    │  orders delivered: {}", d.orders_delivered);
    println!("    │  orders cancelled: {}", d.orders_cancelled);
    println!(
        "    │  revenue:          {:.2} €",
        d.revenue_cents as f64 / 100.0
    );
    println!("    │  customers:        {}", d.customers.len());
    println!("    └─────────────────────────────────");
}
