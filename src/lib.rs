//! # eventually-projection
//!
//! Pull-based, database-agnostic projection runner for [`eventually-any`] event
//! stores.
//!
//! ## Overview
//!
//! Projections (also called read models or materialised views) are the query
//! side of an event-sourced system.  They consume the event stream and build
//! whatever data shape the application needs for reading — a summary table, a
//! denormalised view, a search index entry, etc.
//!
//! This crate is **pull-based**: nothing runs in the background.  You call
//! [`ProjectionRunner::run_once`] (or [`ProjectionRunner::run_until_caught_up`])
//! from wherever makes sense in your application — a scheduled job, a request
//! handler, a Tokio task, a CLI command.
//!
//! ## Core concepts
//!
//! | Concept | What it is |
//! |---|---|
//! | [`RawEvent`] | A single event row as read from the `events` table, before domain deserialisation |
//! | [`Projector`] | Trait you implement — receives a `RawEvent`, updates your read model |
//! | [`Checkpoint`] | Trait you implement — persists and loads the last-seen global position |
//! | [`ProjectionSource`] | Whether to consume all streams or one specific stream |
//! | [`ProjectionRunner`] | Wires source → projector → checkpoint together |
//!
//! ## Why raw events?
//!
//! Projections often span *multiple* aggregate types (e.g. a dashboard that
//! aggregates `Order`, `Customer`, and `Product` events).  Forcing a single
//! generic event type would be awkward.  Instead the runner hands you the raw
//! JSON bytes and metadata so you can deserialise only the event types you
//! care about and ignore the rest — a natural filter-map pattern.
//!
//! ## Checkpoint storage
//!
//! The [`Checkpoint`] trait is intentionally open.  Implement it however fits
//! your stack:
//!
//! - [`SqlCheckpoint`] — stores the position in a table in the **same** database
//!   as the event store (atomic with projection updates when used in a
//!   transaction — see [`ProjectionRunner::run_once_in_tx`]).
//! - Roll your own: Redis `SET`, a file, an in-memory `AtomicU64`, anything.
//!
//! ## Tracing
//!
//! Structured logging is optional.  Enable the `tracing` feature to activate
//! log output from the runner and daemon:
//!
//! ```toml
//! eventually-projection = { version = "…", features = ["tracing"] }
//! ```
//!
//! Without the feature every log macro is a no-op and the `tracing` crate is
//! not pulled into your dependency graph at all.
//!
//! ## Example
//!
//! ```rust,ignore
//! use eventually_projection::{ProjectionRunner, ProjectionSource, Projector, RawEvent, SqlCheckpoint};
//!
//! struct OrderCountProjector { pool: AnyPool }
//!
//! #[async_trait::async_trait]
//! impl Projector for OrderCountProjector {
//!     type Error = anyhow::Error;
//!
//!     async fn handle(&mut self, event: RawEvent) -> Result<(), Self::Error> {
//!         if event.event_type == "OrderPlaced" {
//!             sqlx::query("INSERT INTO order_counts (date, count) VALUES (CURRENT_DATE, 1) \
//!                          ON CONFLICT (date) DO UPDATE SET count = order_counts.count + 1")
//!                 .execute(&self.pool).await?;
//!         }
//!         Ok(())
//!     }
//! }
//!
//! let checkpoint = SqlCheckpoint::new(pool.clone(), "order_count_projection").await?;
//! let runner = ProjectionRunner::new(pool, ProjectionSource::AllStreams)
//!     .with_batch_size(100);
//!
//! // Call this on a schedule or in a background task:
//! runner.run_until_caught_up(&mut projector, &mut checkpoint).await?;
//! ```

#![deny(unsafe_code, unused_qualifications)]
#![warn(missing_docs)]

use std::fmt;

use async_trait::async_trait;
use sqlx::{AnyPool, Row};

pub mod checkpoint;
pub mod daemon;
mod logging;

// Bring our conditional macros into scope for this module.
#[allow(unused_imports)]
use logging::{debug, instrument, trace};

pub use checkpoint::{Checkpoint, InMemoryCheckpoint, SqlCheckpoint};
pub use daemon::{BackoffConfig, ProjectionDaemon};

// ── RawEvent ──────────────────────────────────────────────────────────────

/// A single event row fetched from the `events` table, before any domain
/// deserialisation.
///
/// Your [`Projector`] implementation receives `RawEvent`s and can choose to:
/// - Deserialise `payload_bytes` only for event types it cares about.
/// - Ignore events of unknown types entirely.
/// - Read `metadata` for `recorded-at`, `schema-version`, or custom fields.
#[derive(Debug, Clone)]
pub struct RawEvent {
    /// The stream (aggregate) this event belongs to.
    pub stream_id: String,
    /// Per-stream version number (1-based, monotonically increasing per stream).
    pub version: i64,
    /// Global position across **all** streams (monotonically increasing).
    ///
    /// Use this as your checkpoint cursor — not `version`, which is
    /// per-stream.
    pub global_position: i64,
    /// The event type discriminant (matches `Message::name()` in `eventually`).
    pub event_type: String,
    /// Raw JSON bytes of the serialised event payload.
    pub payload_bytes: Vec<u8>,
    /// Event metadata (`recorded-at`, `schema-version`, custom fields…).
    pub metadata: serde_json::Value,
    /// The `schema_version` column value — useful for upcasting inside the
    /// projector if you need domain deserialisation.
    pub schema_version: u32,
}

// ── Projector ─────────────────────────────────────────────────────────────

/// The projection handler.  Implement this for each read model you want to
/// maintain.
///
/// # Contract
///
/// - `handle` is called **in order** of `global_position`.
/// - If `handle` returns `Err`, the runner stops and propagates the error.
///   The checkpoint is **not** advanced, so the event will be retried on the
///   next run.
/// - For idempotency (at-least-once delivery), make your writes upserts or
///   guard them with `IF NOT EXISTS`.
#[async_trait]
pub trait Projector: Send {
    /// The error type returned by [`handle`](Self::handle).
    type Error: fmt::Debug + fmt::Display + Send + Sync + 'static;

    /// Process one event and update the read model.
    ///
    /// The runner calls this once per event, in global-position order.
    async fn handle(&mut self, event: RawEvent) -> Result<(), Self::Error>;
}

// ── ProjectionSource ──────────────────────────────────────────────────────

/// Which events the [`ProjectionRunner`] feeds to the [`Projector`].
#[derive(Debug, Clone)]
pub enum ProjectionSource {
    /// Consume events from **every** stream, ordered by `global_position`.
    ///
    /// Use this for cross-aggregate projections (dashboards, reports, etc.).
    /// The checkpoint position is the last `global_position` seen.
    AllStreams,

    /// Consume events from a **single** named stream only, ordered by
    /// per-stream `version`.
    ///
    /// Use this for single-aggregate projections.
    /// The checkpoint position is the last per-stream `version` seen.
    Stream(String),
}

// ── RunnerError ───────────────────────────────────────────────────────────

/// Errors that can occur during a projection run.
#[derive(Debug, thiserror::Error)]
pub enum RunnerError<PE, CE>
where
    PE: fmt::Debug + fmt::Display,
    CE: fmt::Debug + fmt::Display,
{
    /// The projector returned an error while handling an event.
    #[error("projector failed at position {position}: {source}")]
    Projector {
        /// The `global_position` (or per-stream version) of the failing event.
        position: i64,
        /// The underlying projector error.
        #[source]
        source: PE,
    },

    /// The checkpoint could not be loaded or saved.
    #[error("checkpoint error: {0}")]
    Checkpoint(#[source] CE),

    /// A database error occurred while fetching events.
    #[error("event store query failed: {0}")]
    EventStore(#[source] sqlx::Error),

    /// The `global_position` column is missing — run migrations first.
    #[error("global_position column not found — call ProjectionRunner::run_migrations() first")]
    MigrationRequired,
}

// ── ProjectionRunner ──────────────────────────────────────────────────────

/// Wires together the event store, a [`Projector`], and a [`Checkpoint`].
///
/// Create one runner per logical projection.  The runner is cheap to clone
/// (it holds an `AnyPool` which is an `Arc` internally).
#[derive(Debug, Clone)]
pub struct ProjectionRunner {
    pool: AnyPool,
    source: ProjectionSource,
    batch_size: u32,
}

impl ProjectionRunner {
    /// Create a new runner.
    ///
    /// Call [`Self::run_migrations`] once before using the runner to ensure the
    /// `global_position` column exists on the `events` table.
    pub fn new(pool: AnyPool, source: ProjectionSource) -> Self {
        Self {
            pool,
            source,
            batch_size: 256,
        }
    }

    /// Set how many events to fetch per database round-trip.
    ///
    /// Larger batches mean fewer round-trips but more memory per batch.
    /// Default: `256`.
    #[must_use]
    pub fn with_batch_size(mut self, n: u32) -> Self {
        assert!(n > 0, "batch_size must be > 0");
        self.batch_size = n;
        self
    }

    /// Returns the configured batch size.
    pub fn batch_size(&self) -> u32 {
        self.batch_size
    }

    /// Apply the schema changes needed by `eventually-projection`.
    ///
    /// This adds a `global_position` column (and supporting index/trigger) to
    /// the `events` table that was created by `eventually-any`.  It is
    /// idempotent — safe to call on every application startup.
    ///
    /// Uses plain DDL rather than sqlx file-based migrations so it does not
    /// conflict with `eventually-any`'s own `_sqlx_migrations` table.
    pub async fn run_migrations(&self) -> Result<(), sqlx::Error> {
        let backend = self.detect_backend().await;
        match backend.as_str() {
            "PostgreSQL" => self.run_migrations_postgres().await,
            "MySQL" => self.run_migrations_mysql().await,
            _ => self.run_migrations_sqlite().await, // SQLite + any other
        }
    }

    async fn run_migrations_postgres(&self) -> Result<(), sqlx::Error> {
        // Sequence — idempotent via IF NOT EXISTS.
        sqlx::query("CREATE SEQUENCE IF NOT EXISTS events_global_position_seq")
            .execute(&self.pool)
            .await?;

        // Column — guard with a DO $$ block so it's a no-op if it exists.
        sqlx::query(
            "DO $$ BEGIN
               IF NOT EXISTS (
                 SELECT 1 FROM information_schema.columns
                 WHERE table_name = 'events' AND column_name = 'global_position'
               ) THEN
                 ALTER TABLE events
                   ADD COLUMN global_position BIGINT
                     NOT NULL DEFAULT nextval('events_global_position_seq');
               END IF;
             END $$",
        )
        .execute(&self.pool)
        .await?;

        // Index — idempotent via IF NOT EXISTS.
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS events_global_position_idx \
             ON events (global_position)",
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn run_migrations_sqlite(&self) -> Result<(), sqlx::Error> {
        // Check whether the column already exists.
        let exists: bool = sqlx::query(
            "SELECT COUNT(*) as cnt FROM pragma_table_info('events') \
             WHERE name = 'global_position'",
        )
        .fetch_one(&self.pool)
        .await
        .map(|row| row.try_get::<i64, _>("cnt").unwrap_or(0) > 0)
        .unwrap_or(false);

        if !exists {
            sqlx::query("ALTER TABLE events ADD COLUMN global_position INTEGER NOT NULL DEFAULT 0")
                .execute(&self.pool)
                .await?;

            // Back-fill existing rows using rowid as a stable insertion-order integer.
            sqlx::query("UPDATE events SET global_position = rowid")
                .execute(&self.pool)
                .await?;
        }

        // Trigger — DROP + CREATE so it is always in sync even if it existed before.
        sqlx::query("DROP TRIGGER IF EXISTS events_assign_global_position")
            .execute(&self.pool)
            .await?;

        sqlx::query(
            "CREATE TRIGGER events_assign_global_position
             AFTER INSERT ON events
             FOR EACH ROW
             WHEN NEW.global_position = 0
             BEGIN
               UPDATE events
               SET global_position = (
                 SELECT COALESCE(MAX(global_position), 0) + 1
                 FROM events
                 WHERE global_position != 0
               )
               WHERE rowid = NEW.rowid;
             END",
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS events_global_position_idx \
             ON events (global_position)",
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn run_migrations_mysql(&self) -> Result<(), sqlx::Error> {
        // Sequence helper table.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS events_position_seq (
                 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY
             )",
        )
        .execute(&self.pool)
        .await?;

        // Check if global_position column exists.
        let exists: bool = sqlx::query(
            "SELECT COUNT(*) as cnt
             FROM information_schema.columns
             WHERE table_schema = DATABASE()
               AND table_name = 'events'
               AND column_name = 'global_position'",
        )
        .fetch_one(&self.pool)
        .await
        .map(|row| row.try_get::<i64, _>("cnt").unwrap_or(0) > 0)
        .unwrap_or(false);

        if !exists {
            sqlx::query("ALTER TABLE events ADD COLUMN global_position BIGINT NOT NULL DEFAULT 0")
                .execute(&self.pool)
                .await?;

            // Back-fill in stream + version order.
            sqlx::query(
                "SET @pos := 0; \
                 UPDATE events SET global_position = (@pos := @pos + 1) \
                 ORDER BY event_stream_id, `version`",
            )
            .execute(&self.pool)
            .await?;
        }

        // Trigger.
        sqlx::query("DROP TRIGGER IF EXISTS events_assign_global_position")
            .execute(&self.pool)
            .await?;

        sqlx::query(
            "CREATE TRIGGER events_assign_global_position
             BEFORE INSERT ON events
             FOR EACH ROW
             BEGIN
               INSERT INTO events_position_seq VALUES (NULL);
               SET NEW.global_position = LAST_INSERT_ID();
             END",
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS events_global_position_idx \
             ON events (global_position)",
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    // ── Core run methods ──────────────────────────────────────────────────

    /// Fetch and process **one batch** of events, then advance the checkpoint.
    ///
    /// Returns the number of events processed.  Returns `0` when the
    /// projection is fully caught up (no new events since last run).
    ///
    /// The checkpoint is advanced **after** the entire batch is processed
    /// successfully.  If the projector errors mid-batch, the checkpoint stays
    /// at the previous position and the failing event will be retried.
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(skip(self, projector, checkpoint), fields(source = ?self.source, batch = self.batch_size))
    )]
    pub async fn run_once<P, C>(
        &self,
        projector: &mut P,
        checkpoint: &mut C,
    ) -> Result<usize, RunnerError<P::Error, C::Error>>
    where
        P: Projector,
        C: Checkpoint,
    {
        let from_position = checkpoint.load().await.map_err(RunnerError::Checkpoint)?;

        debug!(from_position, "fetching next batch");

        let events = self.fetch_batch(from_position).await?;
        let count = events.len();

        if count == 0 {
            trace!("caught up — no new events");
            return Ok(0);
        }

        let last_position = events
            .last()
            .map(|e| e.global_position)
            .unwrap_or(from_position);

        for event in events {
            let pos = event.global_position;
            projector
                .handle(event)
                .await
                .map_err(|source| RunnerError::Projector {
                    position: pos,
                    source,
                })?;
        }

        checkpoint
            .save(last_position)
            .await
            .map_err(RunnerError::Checkpoint)?;

        debug!(last_position, processed = count, "batch complete");
        Ok(count)
    }

    /// Keep calling [`run_once`] until no new events are available.
    ///
    /// Returns the total number of events processed across all batches.
    ///
    /// This is the typical entry point for a catch-up pass.  For a continuous
    /// background processor, call this in a loop with a sleep between
    /// iterations.
    pub async fn run_until_caught_up<P, C>(
        &self,
        projector: &mut P,
        checkpoint: &mut C,
    ) -> Result<usize, RunnerError<P::Error, C::Error>>
    where
        P: Projector,
        C: Checkpoint,
    {
        let mut total = 0;
        loop {
            let n = self.run_once(projector, checkpoint).await?;
            total += n;
            if n == 0 {
                break;
            }
        }
        Ok(total)
    }

    // ── Internal: event fetching ──────────────────────────────────────────

    async fn detect_backend(&self) -> String {
        self.pool
            .acquire()
            .await
            .map(|c| c.backend_name().to_string())
            .unwrap_or_default()
    }

    async fn fetch_batch<PE, CE>(
        &self,
        from_position: i64,
    ) -> Result<Vec<RawEvent>, RunnerError<PE, CE>>
    where
        PE: fmt::Debug + fmt::Display,
        CE: fmt::Debug + fmt::Display,
    {
        let backend = self.detect_backend().await;
        let batch = self.batch_size as i64;

        let rows = match (&self.source, backend.as_str()) {
            // ── All streams ───────────────────────────────────────────────
            (ProjectionSource::AllStreams, "PostgreSQL") => {
                sqlx::query(
                    r#"SELECT event_stream_id, "version", global_position, "type",
                              event, CAST(metadata AS text) as metadata, schema_version
                       FROM events
                       WHERE global_position > $1
                       ORDER BY global_position
                       LIMIT $2"#,
                )
                .bind(from_position)
                .bind(batch)
                .fetch_all(&self.pool)
                .await
            }
            (ProjectionSource::AllStreams, "MySQL") => {
                sqlx::query(
                    r"SELECT event_stream_id, `version`, global_position, `type`,
                             event, CAST(metadata AS char) as metadata, schema_version
                      FROM events
                      WHERE global_position > ?
                      ORDER BY global_position
                      LIMIT ?",
                )
                .bind(from_position)
                .bind(batch)
                .fetch_all(&self.pool)
                .await
            }
            (ProjectionSource::AllStreams, _) => {
                // SQLite and any other AnyPool backend
                sqlx::query(
                    r#"SELECT event_stream_id, "version", global_position, "type",
                              event, metadata, schema_version
                       FROM events
                       WHERE global_position > $1
                       ORDER BY global_position
                       LIMIT $2"#,
                )
                .bind(from_position)
                .bind(batch)
                .fetch_all(&self.pool)
                .await
            }

            // ── Single stream ─────────────────────────────────────────────
            (ProjectionSource::Stream(stream_id), "PostgreSQL") => {
                sqlx::query(
                    r#"SELECT event_stream_id, "version", global_position, "type",
                              event, CAST(metadata AS text) as metadata, schema_version
                       FROM events
                       WHERE event_stream_id = $1 AND global_position > $2
                       ORDER BY global_position
                       LIMIT $3"#,
                )
                .bind(stream_id)
                .bind(from_position)
                .bind(batch)
                .fetch_all(&self.pool)
                .await
            }
            (ProjectionSource::Stream(stream_id), "MySQL") => {
                sqlx::query(
                    r"SELECT event_stream_id, `version`, global_position, `type`,
                             event, CAST(metadata AS char) as metadata, schema_version
                      FROM events
                      WHERE event_stream_id = ? AND global_position > ?
                      ORDER BY global_position
                      LIMIT ?",
                )
                .bind(stream_id)
                .bind(from_position)
                .bind(batch)
                .fetch_all(&self.pool)
                .await
            }
            (ProjectionSource::Stream(stream_id), _) => {
                sqlx::query(
                    r#"SELECT event_stream_id, "version", global_position, "type",
                              event, metadata, schema_version
                       FROM events
                       WHERE event_stream_id = $1 AND global_position > $2
                       ORDER BY global_position
                       LIMIT $3"#,
                )
                .bind(stream_id)
                .bind(from_position)
                .bind(batch)
                .fetch_all(&self.pool)
                .await
            }
        }
        .map_err(|err| {
            // Detect the common case where the migration hasn't been run yet.
            let msg = err.to_string();
            if msg.contains("global_position") && msg.contains("no such column") {
                RunnerError::MigrationRequired
            } else {
                RunnerError::EventStore(err)
            }
        })?;

        rows.iter()
            .map(|row| parse_row(row))
            .collect::<Result<Vec<_>, _>>()
            .map_err(RunnerError::EventStore)
    }
}

// ── Row parsing ───────────────────────────────────────────────────────────

fn parse_row(row: &sqlx::any::AnyRow) -> Result<RawEvent, sqlx::Error> {
    let stream_id: String = row.try_get("event_stream_id")?;
    let version: i64 = row
        .try_get::<i32, _>("version")
        .map(|v| v as i64)
        .or_else(|_| row.try_get("version"))?;
    let global_position: i64 = row
        .try_get::<i32, _>("global_position")
        .map(|v| v as i64)
        .or_else(|_| row.try_get("global_position"))?;
    let event_type: String = row.try_get("type")?;
    let payload_bytes: Vec<u8> = row.try_get("event")?;
    let schema_version: u32 = row
        .try_get::<i32, _>("schema_version")
        .map(|v| v as u32)
        .unwrap_or(1);

    // metadata may be stored as text (SQLite) or jsonb (Postgres) or JSON (MySQL)
    let metadata: serde_json::Value = {
        let raw: String = row.try_get("metadata").or_else(|_| {
            row.try_get::<Vec<u8>, _>("metadata")
                .map(|b| String::from_utf8_lossy(&b).into_owned())
        })?;
        serde_json::from_str(&raw).unwrap_or(serde_json::Value::Object(Default::default()))
    };

    Ok(RawEvent {
        stream_id,
        version,
        global_position,
        event_type,
        payload_bytes,
        metadata,
        schema_version,
    })
}
