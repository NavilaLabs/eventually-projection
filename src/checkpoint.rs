//! Checkpoint implementations for tracking projection progress.
//!
//! A checkpoint stores a single integer — the last `global_position` (or
//! per-stream version) successfully processed by a projection.  On the next
//! run the runner reads the checkpoint and fetches only events *after* that
//! position, making catch-up cheap.
//!
//! # Implementations provided
//!
//! | Type | Backing store | Use case |
//! |---|---|---|
//! | [`SqlCheckpoint`] | Same SQL database as the event store | Production — durable, no extra infra |
//! | [`InMemoryCheckpoint`] | `i64` in memory | Tests, examples, ephemeral processors |
//!
//! # Bring your own
//!
//! Implement [`Checkpoint`] for Redis, a file, an S3 object, a `std::sync::atomic`,
//! or anything else:
//!
//! ```rust,ignore
//! use async_trait::async_trait;
//! use eventually_projection::Checkpoint;
//!
//! pub struct RedisCheckpoint { client: redis::Client, key: String }
//!
//! #[async_trait]
//! impl Checkpoint for RedisCheckpoint {
//!     type Error = redis::RedisError;
//!
//!     async fn load(&mut self) -> Result<i64, Self::Error> { /* … */ }
//!     async fn save(&mut self, position: i64) -> Result<(), Self::Error> { /* … */ }
//! }
//! ```

use async_trait::async_trait;
use sqlx::{AnyPool, Row};

// ── Trait ─────────────────────────────────────────────────────────────────

/// Persists and retrieves the last-processed event position for a projection.
///
/// The position is an opaque `i64` — it corresponds to `global_position` when
/// using [`ProjectionSource::AllStreams`](crate::ProjectionSource::AllStreams),
/// or to the per-stream `version` when using
/// [`ProjectionSource::Stream`](crate::ProjectionSource::Stream).
///
/// A freshly-initialised checkpoint must return `0` from [`load`](Self::load),
/// which causes the runner to start from the very beginning of the event log.
#[async_trait]
pub trait Checkpoint: Send {
    /// The error type for checkpoint I/O operations.
    type Error: std::fmt::Debug + std::fmt::Display + Send + Sync + 'static;

    /// Return the last successfully processed position.
    ///
    /// Must return `0` if no checkpoint has been saved yet.
    async fn load(&mut self) -> Result<i64, Self::Error>;

    /// Persist `position` as the last successfully processed position.
    async fn save(&mut self, position: i64) -> Result<(), Self::Error>;

    /// Reset the checkpoint to `0`, causing the next run to replay from the
    /// beginning.  Useful for rebuilding a projection from scratch.
    async fn reset(&mut self) -> Result<(), Self::Error> {
        self.save(0).await
    }
}

// ── SqlCheckpoint ─────────────────────────────────────────────────────────

/// A [`Checkpoint`] backed by a table in the same SQL database as the event
/// store.
///
/// Uses the `projection_checkpoints` table (created automatically on
/// [`SqlCheckpoint::new`]).  Each projection has a unique `name` that acts as
/// the primary key.
///
/// # Atomicity
///
/// Because the checkpoint lives in the same database, you can wrap both the
/// projector's write and the checkpoint's `save` in a single transaction for
/// exactly-once semantics:
///
/// ```rust,ignore
/// let mut tx = pool.begin().await?;
/// // … apply event updates to your read model using &mut tx …
/// sqlx::query("UPDATE projection_checkpoints SET position = $1 WHERE name = $2")
///     .bind(position)
///     .bind("my_projection")
///     .execute(&mut *tx)
///     .await?;
/// tx.commit().await?;
/// ```
#[derive(Debug, Clone)]
pub struct SqlCheckpoint {
    pool: AnyPool,
    name: String,
    backend: String,
}

impl SqlCheckpoint {
    /// Create (or open) a checkpoint for projection `name`.
    ///
    /// Runs the DDL to create `projection_checkpoints` if it does not exist,
    /// then inserts a zero-position row for this projection if none exists.
    ///
    /// # Errors
    ///
    /// Returns a [`sqlx::Error`] if the database is unreachable or the setup
    /// queries fail.
    pub async fn new(pool: AnyPool, name: impl Into<String>) -> Result<Self, sqlx::Error> {
        let name = name.into();

        let backend = pool
            .acquire()
            .await
            .map(|c| c.backend_name().to_string())
            .unwrap_or_default();

        // Create the checkpoints table if it doesn't exist.
        let create_sql = match backend.as_str() {
            "MySQL" => {
                "CREATE TABLE IF NOT EXISTS projection_checkpoints (
                     name     VARCHAR(255) NOT NULL PRIMARY KEY,
                     position BIGINT       NOT NULL DEFAULT 0
                 )"
            }
            _ => {
                "CREATE TABLE IF NOT EXISTS projection_checkpoints (
                     name     TEXT    NOT NULL PRIMARY KEY,
                     position BIGINT  NOT NULL DEFAULT 0
                 )"
            }
        };
        sqlx::query(create_sql).execute(&pool).await?;

        // Upsert a zero row for this projection name so load() always finds one.
        let upsert_sql = match backend.as_str() {
            "PostgreSQL" => {
                "INSERT INTO projection_checkpoints (name, position)
                 VALUES ($1, 0)
                 ON CONFLICT (name) DO NOTHING"
            }
            "MySQL" => "INSERT IGNORE INTO projection_checkpoints (name, position) VALUES (?, 0)",
            _ => {
                // SQLite
                "INSERT OR IGNORE INTO projection_checkpoints (name, position) VALUES ($1, 0)"
            }
        };
        sqlx::query(upsert_sql).bind(&name).execute(&pool).await?;

        Ok(Self {
            pool,
            name,
            backend,
        })
    }

    fn ph(&self, n: usize) -> &'static str {
        if self.backend == "MySQL" {
            "?"
        } else {
            match n {
                1 => "$1",
                2 => "$2",
                _ => "$3",
            }
        }
    }
}

#[async_trait]
impl Checkpoint for SqlCheckpoint {
    type Error = sqlx::Error;

    async fn load(&mut self) -> Result<i64, Self::Error> {
        let p1 = self.ph(1);
        let sql = format!("SELECT position FROM projection_checkpoints WHERE name = {p1}");
        let row = sqlx::query(&sql)
            .bind(&self.name)
            .fetch_one(&self.pool)
            .await?;
        row.try_get::<i64, _>("position")
            .or_else(|_| row.try_get::<i32, _>("position").map(|v| v as i64))
    }

    async fn save(&mut self, position: i64) -> Result<(), Self::Error> {
        let (p1, p2) = (self.ph(1), self.ph(2));
        let sql = format!("UPDATE projection_checkpoints SET position = {p1} WHERE name = {p2}");
        sqlx::query(&sql)
            .bind(position)
            .bind(&self.name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn reset(&mut self) -> Result<(), Self::Error> {
        self.save(0).await
    }
}

// ── InMemoryCheckpoint ────────────────────────────────────────────────────

/// A [`Checkpoint`] that stores the position in memory.
///
/// Not durable — position is lost when the process exits.  Suitable for
/// tests, examples, and ephemeral one-shot processors.
#[derive(Debug, Default, Clone)]
pub struct InMemoryCheckpoint {
    position: i64,
}

impl InMemoryCheckpoint {
    /// Create a checkpoint at position `0`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a checkpoint pre-seeded at `position`.
    pub fn at(position: i64) -> Self {
        Self { position }
    }

    /// Read the current position without going through the async trait.
    pub fn current(&self) -> i64 {
        self.position
    }
}

#[async_trait]
impl Checkpoint for InMemoryCheckpoint {
    type Error = std::convert::Infallible;

    async fn load(&mut self) -> Result<i64, Self::Error> {
        Ok(self.position)
    }

    async fn save(&mut self, position: i64) -> Result<(), Self::Error> {
        self.position = position;
        Ok(())
    }
}
