//! Integration tests for [`ProjectionDaemon`].

#![cfg(feature = "sqlite")]

use async_trait::async_trait;
use eventually::event::Envelope;
use eventually::event::store::Appender;
use eventually::message::Message;
use eventually::version;
use eventually_any::event::Store;
use eventually_projection::{
    BackoffConfig, InMemoryCheckpoint, ProjectionDaemon, ProjectionRunner, ProjectionSource,
    Projector, RawEvent,
};
use serde::{Deserialize, Serialize};
use sqlx::any::install_default_drivers;
use std::sync::{Arc, Mutex};
use std::time::Duration;

// ── Helpers ───────────────────────────────────────────────────────────────

/// Each test gets its own named in-memory SQLite database so concurrent tests
/// don't share state or race on migrations.
async fn make_pool(name: &str) -> sqlx::AnyPool {
    install_default_drivers();
    sqlx::any::AnyPoolOptions::new()
        .max_connections(4)
        .connect(&format!("sqlite:file:{name}?mode=memory&cache=shared"))
        .await
        .unwrap()
}

async fn bootstrap(pool: &sqlx::AnyPool) {
    eventually_any::run_migrations(pool).await.unwrap();
    ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams)
        .await
        .run_migrations()
        .await
        .unwrap();
}

// ── Test event ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Evt {
    Happened { n: u64 },
}

impl Message for Evt {
    fn name(&self) -> &'static str {
        "Happened"
    }
}

// ── Counting projector ────────────────────────────────────────────────────

/// Wraps Arc<Mutex<u64>> so it can be cloned cheaply — both the daemon task
/// and the test body share the same underlying counter without extra allocation.
#[derive(Clone, Default)]
struct Counter(Arc<Mutex<u64>>);

impl Counter {
    fn get(&self) -> u64 {
        *self.0.lock().unwrap()
    }
}

#[async_trait]
impl Projector for Counter {
    type Error = std::convert::Infallible;

    async fn handle(&mut self, _event: RawEvent) -> Result<(), Self::Error> {
        *self.0.lock().unwrap() += 1;
        Ok(())
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────

/// Daemon picks up events and both projections see them.
#[tokio::test]
async fn daemon_runs_multiple_projections() {
    let pool = make_pool("daemon_multi").await;
    bootstrap(&pool).await;

    let store: Store<String, Evt, _> =
        Store::new(pool.clone(), eventually::serde::Json::<Evt>::default())
            .await
            .unwrap();

    for i in 0u64..5 {
        store
            .append(
                format!("s-{i}"),
                version::Check::MustBe(0),
                vec![Envelope::from(Evt::Happened { n: i })],
            )
            .await
            .unwrap();
    }

    // counter_a / counter_b are moved into the daemon.
    // a / b are cheap Arc clones retained for watching and asserting.
    let counter_a = Counter::default();
    let counter_b = Counter::default();
    let a = counter_a.clone();
    let b = counter_b.clone();

    let mut daemon = ProjectionDaemon::new();

    daemon.register_with_config(
        ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams)
            .await
            .with_batch_size(10),
        counter_a,
        InMemoryCheckpoint::new(),
        BackoffConfig {
            min_idle: Duration::from_millis(10),
            max_idle: Duration::from_millis(100),
            ..Default::default()
        },
    );
    daemon.register_with_config(
        ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams)
            .await
            .with_batch_size(10),
        counter_b,
        InMemoryCheckpoint::new(),
        BackoffConfig {
            min_idle: Duration::from_millis(10),
            max_idle: Duration::from_millis(100),
            ..Default::default()
        },
    );

    let token = daemon.cancellation_token();

    // The watcher moves its own clones into the async block.
    let a_watch = a.clone();
    let b_watch = b.clone();

    tokio::spawn(async move {
        for _ in 0..200 {
            if a_watch.get() >= 5 && b_watch.get() >= 5 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        token.cancel();
    });

    daemon.run_until_cancelled().await;

    // a and b were not moved — they still point at the same Arc as the projectors.
    assert_eq!(a.get(), 5, "projection A must have seen all 5 events");
    assert_eq!(b.get(), 5, "projection B must have seen all 5 events");
}

/// Events appended after the daemon starts are also picked up (incremental).
#[tokio::test]
async fn daemon_picks_up_events_appended_while_running() {
    let pool = make_pool("daemon_incremental").await;
    bootstrap(&pool).await;

    // counter is moved into the daemon; c is the shared Arc handle kept for
    // the watcher closure and the final assert — no extra allocation.
    let counter = Counter::default();
    let c = counter.clone();

    let mut daemon = ProjectionDaemon::new();
    daemon.register_with_config(
        ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams)
            .await
            .with_batch_size(10),
        counter,
        InMemoryCheckpoint::new(),
        BackoffConfig {
            min_idle: Duration::from_millis(10),
            max_idle: Duration::from_millis(50),
            ..Default::default()
        },
    );

    let token = daemon.cancellation_token();
    let pool2 = pool.clone();

    let value = c.clone();
    tokio::spawn(async move {
        let store2: Store<String, Evt, _> =
            Store::new(pool2, eventually::serde::Json::<Evt>::default())
                .await
                .unwrap();

        for i in 0u64..3 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            store2
                .append(
                    format!("live-{i}"),
                    version::Check::MustBe(0),
                    vec![Envelope::from(Evt::Happened { n: i })],
                )
                .await
                .unwrap();
        }

        for _ in 0..100 {
            if value.get() >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        token.cancel();
    });

    daemon.run_until_cancelled().await;

    // c shares the Arc with the projector — assert without any move or clone.
    assert_eq!(c.get(), 3, "must see all 3 live events");
}

/// Cancellation stops all tasks promptly.
#[tokio::test]
async fn daemon_stops_on_cancellation() {
    let pool = make_pool("daemon_cancel").await;
    bootstrap(&pool).await;

    let mut daemon = ProjectionDaemon::new();
    daemon.register_with_config(
        ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams).await,
        Counter::default(),
        InMemoryCheckpoint::new(),
        BackoffConfig {
            min_idle: Duration::from_millis(10),
            max_idle: Duration::from_millis(50),
            ..Default::default()
        },
    );

    let token = daemon.cancellation_token();

    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        token.cancel();
    });

    let start = std::time::Instant::now();
    daemon.run_until_cancelled().await;

    assert!(
        start.elapsed() < Duration::from_secs(1),
        "daemon did not stop promptly"
    );
}
