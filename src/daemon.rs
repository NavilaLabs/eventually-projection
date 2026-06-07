//! Background daemon for running projections continuously.
//!
//! # Overview
//!
//! [`ProjectionDaemon`] spawns one Tokio task per projection, each running an
//! independent poll loop with adaptive backoff.  All tasks share a single
//! [`CancellationToken`] so the whole daemon shuts down cleanly on a single
//! signal (Ctrl+C, SIGTERM, etc.).
//!
//! ```rust,ignore
//! use eventually_projection::{
//!     ProjectionDaemon, ProjectionRunner, ProjectionSource, SqlCheckpoint,
//! };
//!
//! // Build your daemon once at application startup.
//! let mut daemon = ProjectionDaemon::new();
//!
//! daemon.register(
//!     ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams).await,
//!     DashboardProjector::new(pool.clone()),
//!     SqlCheckpoint::new(pool.clone(), "dashboard").await?,
//! );
//!
//! daemon.register(
//!     ProjectionRunner::new(pool.clone(), ProjectionSource::AllStreams).await,
//!     OrderIndexProjector::new(search_client.clone()),
//!     SqlCheckpoint::new(pool.clone(), "order_index").await?,
//! );
//!
//! // Returns when the cancellation token is cancelled (e.g. Ctrl+C).
//! let token = daemon.cancellation_token();
//! tokio::spawn(async move {
//!     tokio::signal::ctrl_c().await.ok();
//!     token.cancel();
//! });
//! daemon.run_until_cancelled().await;
//! ```
//!
//! # Backoff behaviour
//!
//! Each projection loop adapts its poll interval based on what happened in
//! the last cycle:
//!
//! | Outcome | Next sleep |
//! |---|---|
//! | Full batch processed (may be more) | 0 ms — poll immediately |
//! | Partial batch (caught up for now) | [`BackoffConfig::min_idle`] |
//! | Zero events (fully caught up) | sleep grows toward [`BackoffConfig::max_idle`] |
//! | Error | exponential backoff toward [`BackoffConfig::max_error`] |
//!
//! This means a busy event stream causes continuous polling with zero sleep,
//! while a quiet system settles to one cheap `SELECT` per projection every
//! few seconds.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "tracing")]
use tracing::{error, info, warn};

use crate::{Checkpoint, ProjectionRunner, Projector, RunnerError};

/// Timing parameters for the poll loop of a single projection task.
#[derive(Debug, Clone)]
pub struct BackoffConfig {
    /// Sleep duration when the projection is fully caught up and there are no
    /// new events.  The actual sleep grows from this toward
    /// [`max_idle`](Self::max_idle) on consecutive empty polls.
    ///
    /// Default: 100 ms.
    pub min_idle: Duration,

    /// Maximum sleep duration when consistently idle.
    ///
    /// Default: 5 s.
    pub max_idle: Duration,

    /// Initial sleep duration after a recoverable error.
    ///
    /// Default: 500 ms.
    pub min_error: Duration,

    /// Maximum sleep duration after repeated errors.
    ///
    /// Default: 30 s.
    pub max_error: Duration,

    /// The factor by which the sleep grows on consecutive empty polls or
    /// consecutive errors.
    ///
    /// Default: `2.0`.
    pub backoff_factor: f64,

    /// Maximum number of consecutive errors before the task gives up and
    /// exits.  `None` means retry forever.
    ///
    /// Default: `None`.
    pub max_consecutive_errors: Option<u32>,
}

impl Default for BackoffConfig {
    fn default() -> Self {
        Self {
            min_idle:  Duration::from_millis(100),
            max_idle:  Duration::from_millis(5_000),
            min_error: Duration::from_millis(500),
            max_error: Duration::from_millis(30_000),
            backoff_factor: 2.0,
            max_consecutive_errors: None,
        }
    }
}

/// A supervisor that runs multiple projections concurrently as Tokio tasks.
///
/// Each projection gets its own independent poll loop.  All loops share a
/// single [`CancellationToken`] for coordinated shutdown.
///
/// # Spawning behaviour
///
/// Tasks are spawned when [`run_until_cancelled`](Self::run_until_cancelled)
/// is called — **not** when [`register`](Self::register) is called.  This
/// lets you register all projections before starting the daemon.
pub struct ProjectionDaemon {
    token: CancellationToken,
    registrations: Vec<BoxedRegistration>,
}

// Type-erased registration so we can store heterogeneous projectors.
type BoxedRegistration =
    Box<dyn FnOnce(CancellationToken) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

impl ProjectionDaemon {
    /// Create a new daemon with default backoff settings.
    pub fn new() -> Self {
        Self {
            token: CancellationToken::new(),
            registrations: Vec::new(),
        }
    }

    /// Return a clone of the shared [`CancellationToken`].
    ///
    /// Call `token.cancel()` to stop all projection tasks.  Typically you
    /// wire this to `tokio::signal::ctrl_c()` or your application's shutdown
    /// hook.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.token.clone()
    }

    /// Register a projection with default backoff settings.
    ///
    /// The projector and checkpoint are moved into the background task.
    pub fn register<P, C>(&mut self, runner: ProjectionRunner, projector: P, checkpoint: C)
    where
        P: Projector + Send + 'static,
        C: Checkpoint + Send + 'static,
        P::Error: Send + Sync + 'static,
        C::Error: Send + Sync + 'static,
    {
        self.register_with_config(runner, projector, checkpoint, BackoffConfig::default());
    }

    /// Register a projection with custom backoff settings.
    pub fn register_with_config<P, C>(
        &mut self,
        runner: ProjectionRunner,
        projector: P,
        checkpoint: C,
        config: BackoffConfig,
    ) where
        P: Projector + Send + 'static,
        C: Checkpoint + Send + 'static,
        P::Error: Send + Sync + 'static,
        C::Error: Send + Sync + 'static,
    {
        let registration: BoxedRegistration = Box::new(move |token: CancellationToken| {
            Box::pin(run_projection_loop(
                runner, projector, checkpoint, config, token,
            ))
        });
        self.registrations.push(registration);
    }

    /// Spawn all registered projections and wait until the cancellation token
    /// is cancelled or all tasks exit.
    ///
    /// This is the main entry point.  Call it from your `main` or a
    /// long-lived Tokio task.
    #[cfg_attr(not(feature = "tracing"), allow(unused_variables))]
    pub async fn run_until_cancelled(mut self) {
        let mut set = JoinSet::new();
        let token = self.token.clone();

        info!(
            "projection daemon starting {} projection(s)",
            self.registrations.len()
        );

        for registration in self.registrations.drain(..) {
            let task_future = registration(token.clone());
            set.spawn(task_future);
        }

        while let Some(result) = set.join_next().await {
            match result {
                Ok(()) => {}
                Err(e) if e.is_cancelled() => {}
                Err(e) => { error!("projection task panicked: {e}"); }
            }
        }

        info!("projection daemon stopped");
    }
}

impl Default for ProjectionDaemon {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg_attr(not(feature = "tracing"), allow(unused_variables))]
async fn run_projection_loop<P, C>(
    runner: ProjectionRunner,
    mut projector: P,
    mut checkpoint: C,
    config: BackoffConfig,
    token: CancellationToken,
) where
    P: Projector,
    C: Checkpoint,
    P::Error: std::fmt::Debug + std::fmt::Display + Send + Sync + 'static,
    C::Error: std::fmt::Debug + std::fmt::Display + Send + Sync + 'static,
{
    let batch_size = runner.batch_size() as usize;
    let mut idle_sleep  = config.min_idle;
    let mut error_sleep = config.min_error;
    let mut consecutive_errors: u32 = 0;

    info!("projection loop started");

    loop {
        if token.is_cancelled() {
            break;
        }

        match runner.run_once(&mut projector, &mut checkpoint).await {
            Ok(processed) => {
                consecutive_errors = 0;
                error_sleep = config.min_error;

                let sleep = if processed >= batch_size {
                    // Full batch — there may be more immediately.
                    Duration::ZERO
                } else if processed > 0 {
                    // Partial batch — caught up for now, but events may arrive soon.
                    config.min_idle
                } else {
                    // Empty — back off gradually.
                    let current = idle_sleep;
                    idle_sleep = Duration::from_millis(
                        (idle_sleep.as_millis() as f64 * config.backoff_factor) as u64,
                    )
                    .min(config.max_idle);
                    current
                };

                // Reset idle backoff when there was actual work.
                if processed > 0 {
                    idle_sleep = config.min_idle;
                }

                if sleep > Duration::ZERO {
                    sleep_cancellable(sleep, &token).await;
                }
            }

            Err(RunnerError::Projector { position, source }) => {
                consecutive_errors += 1;
                warn!(
                    position,
                    consecutive_errors,
                    error = %source,
                    sleep = ?error_sleep,
                    "projector error — will retry after backoff"
                );

                if let Some(max) = config.max_consecutive_errors {
                    if consecutive_errors >= max {
                        error!(
                            consecutive_errors,
                            "projection loop giving up after too many consecutive errors"
                        );
                        break;
                    }
                }

                let sleep = error_sleep;
                error_sleep = Duration::from_millis(
                    (error_sleep.as_millis() as f64 * config.backoff_factor) as u64,
                )
                .min(config.max_error);
                sleep_cancellable(sleep, &token).await;
            }

            Err(RunnerError::Checkpoint(e)) => {
                // Checkpoint failures are serious — they mean we can't load or
                // save our position.  Treat like projector errors.
                consecutive_errors += 1;
                warn!(
                    consecutive_errors,
                    error = %e,
                    sleep = ?error_sleep,
                    "checkpoint error — will retry after backoff"
                );

                if let Some(max) = config.max_consecutive_errors {
                    if consecutive_errors >= max {
                        error!("projection loop giving up after too many checkpoint errors");
                        break;
                    }
                }

                let sleep = error_sleep;
                error_sleep = Duration::from_millis(
                    (error_sleep.as_millis() as f64 * config.backoff_factor) as u64,
                )
                .min(config.max_error);
                sleep_cancellable(sleep, &token).await;
            }

            Err(e) => {
                error!(error = %e, "fatal projection infrastructure error — stopping loop");
                break;
            }
        }
    }

    info!("projection loop stopped");
}

async fn sleep_cancellable(duration: Duration, token: &CancellationToken) {
    tokio::select! {
        _ = token.cancelled() => {}
        _ = tokio::time::sleep(duration) => {}
    }
}
