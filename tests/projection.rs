//! Integration tests for `eventually-projection`.
//!
//! All tests use SQLite in-memory.  The same logic applies to PostgreSQL and
//! MySQL via the `AnyPool` abstraction.

#![cfg(feature = "sqlite")]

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

// ── Helpers ───────────────────────────────────────────────────────────────

async fn in_memory_pool() -> sqlx::AnyPool {
    install_default_drivers();
    sqlx::any::AnyPoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap()
}

/// Run both eventually-any migrations and projection migrations on `pool`.
async fn bootstrap(pool: &sqlx::AnyPool) {
    eventually_any::run_migrations(pool).await.unwrap();
    let runner = ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams).await;
    runner.run_migrations().await.unwrap();
}

// ── Test event ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum TestEvent {
    Created { value: u64 },
    Incremented { by: u64 },
    Deleted,
}

impl Message for TestEvent {
    fn name(&self) -> &'static str {
        match self {
            TestEvent::Created { .. } => "TestCreated",
            TestEvent::Incremented { .. } => "TestIncremented",
            TestEvent::Deleted => "TestDeleted",
        }
    }
}

// ── Counting projector ────────────────────────────────────────────────────

#[derive(Debug, Default)]
struct CountingProjector {
    seen: Vec<String>,
    total_value: u64,
}

#[async_trait]
impl Projector for CountingProjector {
    type Error = serde_json::Error;

    async fn handle(&mut self, event: RawEvent) -> Result<(), Self::Error> {
        self.seen.push(event.event_type.clone());
        if event.event_type == "TestCreated" {
            // Externally tagged: {"Created":{"value":N}}
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&event.payload_bytes) {
                if let Some(val) = v
                    .get("Created")
                    .and_then(|c| c.get("value"))
                    .and_then(|v| v.as_u64())
                {
                    self.total_value += val;
                }
            }
        }
        Ok(())
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn run_once_processes_events_in_global_position_order() {
    let pool = in_memory_pool().await;
    bootstrap(&pool).await;

    let store = Store::new(
        pool.clone(),
        eventually::serde::Json::<TestEvent>::default(),
    )
    .await
    .unwrap();

    store
        .append(
            "stream-a".to_string(),
            version::Check::MustBe(0),
            vec![
                Envelope::from(TestEvent::Created { value: 10 }),
                Envelope::from(TestEvent::Incremented { by: 5 }),
            ],
        )
        .await
        .unwrap();

    store
        .append(
            "stream-b".to_string(),
            version::Check::MustBe(0),
            vec![Envelope::from(TestEvent::Created { value: 20 })],
        )
        .await
        .unwrap();

    let runner = ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams)
        .await
        .with_batch_size(10);

    let mut projector = CountingProjector::default();
    let mut checkpoint = InMemoryCheckpoint::new();

    let processed = runner
        .run_once(&mut projector, &mut checkpoint)
        .await
        .unwrap();

    assert_eq!(processed, 3);
    assert_eq!(projector.seen.len(), 3);
    assert_eq!(projector.total_value, 30);
    assert!(checkpoint.current() > 0);
}

#[tokio::test]
async fn run_until_caught_up_exhausts_all_events() {
    let pool = in_memory_pool().await;
    bootstrap(&pool).await;

    let store = Store::new(
        pool.clone(),
        eventually::serde::Json::<TestEvent>::default(),
    )
    .await
    .unwrap();

    // Write 5 events across 3 streams.
    for i in 0u64..5 {
        let stream = format!("stream-{}", i % 3);
        let v = store
            .append(
                stream.clone(),
                version::Check::Any,
                vec![Envelope::from(TestEvent::Incremented { by: i })],
            )
            .await
            .unwrap();
        let _ = v;
    }

    let runner = ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams)
        .await
        .with_batch_size(2); // small batch to exercise multiple rounds

    let mut projector = CountingProjector::default();
    let mut checkpoint = InMemoryCheckpoint::new();

    let total = runner
        .run_until_caught_up(&mut projector, &mut checkpoint)
        .await
        .unwrap();

    assert_eq!(total, 5);
    assert_eq!(projector.seen.len(), 5);
}

#[tokio::test]
async fn checkpoint_resumes_from_last_position() {
    let pool = in_memory_pool().await;
    bootstrap(&pool).await;

    let store = Store::new(
        pool.clone(),
        eventually::serde::Json::<TestEvent>::default(),
    )
    .await
    .unwrap();

    store
        .append(
            "stream-x".to_string(),
            version::Check::MustBe(0),
            vec![
                Envelope::from(TestEvent::Created { value: 1 }),
                Envelope::from(TestEvent::Created { value: 2 }),
            ],
        )
        .await
        .unwrap();

    let runner = ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams).await;

    // First run — process 2 events.
    let mut p1 = CountingProjector::default();
    let mut ck = InMemoryCheckpoint::new();
    runner.run_until_caught_up(&mut p1, &mut ck).await.unwrap();
    let saved_position = ck.current();
    assert_eq!(p1.seen.len(), 2);

    // Append 1 more event.
    store
        .append(
            "stream-x".to_string(),
            version::Check::Any,
            vec![Envelope::from(TestEvent::Created { value: 3 })],
        )
        .await
        .unwrap();

    // Second run from saved checkpoint — must process only the new event.
    let mut p2 = CountingProjector::default();
    let mut ck2 = InMemoryCheckpoint::at(saved_position);
    runner.run_until_caught_up(&mut p2, &mut ck2).await.unwrap();

    assert_eq!(p2.seen.len(), 1, "only the new event should be processed");
    assert_eq!(p2.total_value, 3);
}

#[tokio::test]
async fn single_stream_source_ignores_other_streams() {
    let pool = in_memory_pool().await;
    bootstrap(&pool).await;

    let store = Store::new(
        pool.clone(),
        eventually::serde::Json::<TestEvent>::default(),
    )
    .await
    .unwrap();

    store
        .append(
            "watched".to_string(),
            version::Check::MustBe(0),
            vec![Envelope::from(TestEvent::Created { value: 42 })],
        )
        .await
        .unwrap();

    store
        .append(
            "ignored".to_string(),
            version::Check::MustBe(0),
            vec![
                Envelope::from(TestEvent::Created { value: 99 }),
                Envelope::from(TestEvent::Deleted),
            ],
        )
        .await
        .unwrap();

    let runner = ProjectionRunner::new(
        pool.clone(),
        ProjectionSource::Stream("watched".to_string()),
    )
    .await;

    let mut projector = CountingProjector::default();
    let mut checkpoint = InMemoryCheckpoint::new();

    let processed = runner
        .run_until_caught_up(&mut projector, &mut checkpoint)
        .await
        .unwrap();

    assert_eq!(processed, 1, "only events from 'watched' stream");
    assert_eq!(projector.total_value, 42);
}

#[tokio::test]
async fn sql_checkpoint_persists_across_instances() {
    let pool = in_memory_pool().await;
    bootstrap(&pool).await;

    let store = Store::new(
        pool.clone(),
        eventually::serde::Json::<TestEvent>::default(),
    )
    .await
    .unwrap();

    store
        .append(
            "ck-stream".to_string(),
            version::Check::MustBe(0),
            vec![Envelope::from(TestEvent::Created { value: 7 })],
        )
        .await
        .unwrap();

    let runner = ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams).await;

    // First "process" — uses SqlCheckpoint.
    {
        let mut ck = SqlCheckpoint::new(pool.clone(), "test_sql_ck")
            .await
            .unwrap();
        let mut p = CountingProjector::default();
        runner.run_until_caught_up(&mut p, &mut ck).await.unwrap();
        assert_eq!(p.seen.len(), 1);
        // position is now saved in the DB
    }

    // Append a second event.
    store
        .append(
            "ck-stream".to_string(),
            version::Check::Any,
            vec![Envelope::from(TestEvent::Incremented { by: 3 })],
        )
        .await
        .unwrap();

    // Second "process" — new SqlCheckpoint instance for same name resumes.
    {
        let mut ck = SqlCheckpoint::new(pool.clone(), "test_sql_ck")
            .await
            .unwrap();
        let mut p = CountingProjector::default();
        runner.run_until_caught_up(&mut p, &mut ck).await.unwrap();
        assert_eq!(p.seen.len(), 1, "only the new event");
        assert_eq!(p.seen[0], "TestIncremented");
    }
}

#[tokio::test]
async fn second_run_when_caught_up_returns_zero() {
    let pool = in_memory_pool().await;
    bootstrap(&pool).await;

    let store = Store::new(
        pool.clone(),
        eventually::serde::Json::<TestEvent>::default(),
    )
    .await
    .unwrap();

    store
        .append(
            "done".to_string(),
            version::Check::MustBe(0),
            vec![Envelope::from(TestEvent::Deleted)],
        )
        .await
        .unwrap();

    let runner = ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams).await;
    let mut p = CountingProjector::default();
    let mut ck = InMemoryCheckpoint::new();

    runner.run_until_caught_up(&mut p, &mut ck).await.unwrap();

    let second = runner.run_until_caught_up(&mut p, &mut ck).await.unwrap();
    assert_eq!(second, 0, "caught up — nothing to process");
}

#[tokio::test]
async fn batch_size_does_not_affect_correctness() {
    let pool = in_memory_pool().await;
    bootstrap(&pool).await;

    let store = Store::new(
        pool.clone(),
        eventually::serde::Json::<TestEvent>::default(),
    )
    .await
    .unwrap();

    for i in 0u64..20 {
        store
            .append(
                format!("bs-stream-{}", i % 4),
                version::Check::Any,
                vec![Envelope::from(TestEvent::Created { value: i })],
            )
            .await
            .unwrap();
    }

    for batch_size in [1, 3, 7, 20, 100] {
        let runner = ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams)
            .await
            .with_batch_size(batch_size);
        let mut p = CountingProjector::default();
        let mut ck = InMemoryCheckpoint::new();
        let total = runner.run_until_caught_up(&mut p, &mut ck).await.unwrap();
        assert_eq!(
            total, 20,
            "batch_size={batch_size} must process all 20 events"
        );
        // sum 0..20 = 190
        assert_eq!(p.total_value, 190, "batch_size={batch_size}");
    }
}

#[tokio::test]
async fn in_memory_checkpoint_reset_replays_from_start() {
    let pool = in_memory_pool().await;
    bootstrap(&pool).await;

    let store = Store::new(
        pool.clone(),
        eventually::serde::Json::<TestEvent>::default(),
    )
    .await
    .unwrap();

    store
        .append(
            "reset-stream".to_string(),
            version::Check::MustBe(0),
            vec![
                Envelope::from(TestEvent::Created { value: 5 }),
                Envelope::from(TestEvent::Incremented { by: 1 }),
            ],
        )
        .await
        .unwrap();

    let runner = ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams).await;
    let mut p = CountingProjector::default();
    let mut ck = InMemoryCheckpoint::new();

    runner.run_until_caught_up(&mut p, &mut ck).await.unwrap();
    assert_eq!(p.seen.len(), 2);

    // Reset and replay.
    ck.reset().await.unwrap();
    let mut p2 = CountingProjector::default();
    runner.run_until_caught_up(&mut p2, &mut ck).await.unwrap();
    assert_eq!(p2.seen.len(), 2, "full replay after reset");
}
