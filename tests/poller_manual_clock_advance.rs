//! Advancing a manual clock while `JobPoller::poll_and_dispatch` is mid-dispatch
//! must not strand future-scheduled rows behind a stale sleep budget.
//!
//! Regression for a race between `poll_and_dispatch` and `ClockController::advance`:
//! when a poll claims a due long-lived (resident-style) job while another job is
//! parked in the future (`execute_at = t0 + 60s`), `load_and_dispatch_claimed`
//! awaits DB I/O before returning to `main_loop`. If the manual clock advances
//! past `t0 + 60s` during that dispatch window, computing the relative sleep
//! duration BEFORE dispatch returns `60s` against `t0`; `main_loop` then arms
//! `clock.timeout(60s, ...)` against the post-advance clock (`t1 + 60s`) and a
//! `MAX_WAIT` (60s) wall sleep, leaving the now-due job unclaimed until wall
//! `MAX_WAIT` elapses.

mod helpers;

use async_trait::async_trait;
use es_entity::clock::ClockHandle;
use job::{
    CurrentJob, Job, JobCompletion, JobId, JobInitializer, JobRunner, JobSpawner, JobStatus,
    JobSvcConfig, JobType, Jobs,
};
use serde::{Deserialize, Serialize};
use std::sync::Mutex;
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EmptyCfg;

/// Long-lived job (mirrors a resident outbox subscriber): stays running until
/// shutdown, so it never finishes or reschedules on its own to trigger a
/// completion wake on `JobTracker`.
struct IdleUntilShutdownRunner;

#[async_trait]
impl JobRunner for IdleUntilShutdownRunner {
    async fn run(
        &self,
        mut job: CurrentJob,
    ) -> Result<JobCompletion, Box<dyn std::error::Error + Send + Sync>> {
        job.shutdown_requested().await;
        Ok(JobCompletion::RescheduleNow)
    }
}

/// Hooks `JobInitializer::init` (which runs inside `load_and_dispatch_claimed`,
/// after `poll_jobs` has returned its `PollWindow` and before `poll_and_dispatch`
/// returns its `WaitBudget`) so the test can deterministically advance the manual
/// clock during the dispatch window.
struct GateOnInitInitializer {
    job_type: JobType,
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl JobInitializer for GateOnInitInitializer {
    type Config = EmptyCfg;

    fn job_type(&self) -> JobType {
        self.job_type.clone()
    }

    fn init(
        &self,
        _: &Job,
        _: JobSpawner<Self::Config>,
    ) -> Result<Box<dyn JobRunner>, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(tx) = self.entered.lock().expect("entered poisoned").take() {
            let _ = tx.send(());
        }
        if let Some(rx) = self.release.lock().expect("release poisoned").take() {
            let _ = rx.recv_timeout(Duration::from_secs(10));
        }
        Ok(Box::new(IdleUntilShutdownRunner))
    }
}

struct InstantCompleteRunner;

#[async_trait]
impl JobRunner for InstantCompleteRunner {
    async fn run(
        &self,
        _: CurrentJob,
    ) -> Result<JobCompletion, Box<dyn std::error::Error + Send + Sync>> {
        Ok(JobCompletion::Complete)
    }
}

struct InstantCompleteInitializer {
    job_type: JobType,
}

impl JobInitializer for InstantCompleteInitializer {
    type Config = EmptyCfg;

    fn job_type(&self) -> JobType {
        self.job_type.clone()
    }

    fn init(
        &self,
        _: &Job,
        _: JobSpawner<Self::Config>,
    ) -> Result<Box<dyn JobRunner>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Box::new(InstantCompleteRunner))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_clock_advance_during_dispatch_wakes_newly_due_job_immediately() -> anyhow::Result<()>
{
    let pool = helpers::init_pool().await?;
    let (clock, ctrl) = ClockHandle::manual();
    let t0 = clock.now();

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let resident_type = helpers::job_type("manual-clock-resident");
    let future_type = helpers::job_type("manual-clock-future");

    // Seed both jobs before the second `Jobs` instance exists (mirroring a
    // process restart where the rows are already in `job_executions` and no
    // in-process spawn notification is queued on the new poller's tracker):
    // one due now (`t0`), one due at `t0 + 60s`.
    let future_id = JobId::new();
    {
        let mut seed_jobs = Jobs::init(
            JobSvcConfig::builder()
                .pool(pool.clone())
                .clock(clock.clone())
                .build()
                .unwrap(),
        )
        .await?;
        let resident_spawner = seed_jobs.add_initializer(GateOnInitInitializer {
            job_type: resident_type.clone(),
            entered: Mutex::new(None),
            release: Mutex::new(None),
        });
        let future_spawner = seed_jobs.add_initializer(InstantCompleteInitializer {
            job_type: future_type.clone(),
        });
        resident_spawner
            .spawn_at(JobId::new(), EmptyCfg, t0)
            .await?;
        future_spawner
            .spawn_at(future_id, EmptyCfg, t0 + chrono::Duration::seconds(60))
            .await?;
        // Drain the async notifier before opening the poller's `LISTEN`.
        tokio::time::sleep(Duration::from_millis(50)).await;
        seed_jobs.shutdown().await?;
    }

    let mut jobs = Jobs::init(
        JobSvcConfig::builder()
            .pool(pool.clone())
            .clock(clock.clone())
            .build()
            .unwrap(),
    )
    .await?;

    jobs.add_initializer(GateOnInitInitializer {
        job_type: resident_type,
        entered: Mutex::new(Some(entered_tx)),
        release: Mutex::new(Some(release_rx)),
    });
    jobs.add_initializer(InstantCompleteInitializer {
        job_type: future_type,
    });

    jobs.start_poll().await?;

    // Wait until the poller is inside `load_and_dispatch_claimed` for the due job.
    tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(10))).await??;

    // Advance the manual clock past `t0 + 60s` while dispatch is still in flight,
    // then let dispatch finish.
    ctrl.advance(Duration::from_secs(301)).await;
    let _ = release_tx.send(());

    // The future job is already due at `t0 + 301s` and must run immediately,
    // NOT stall for `MAX_WAIT` (60s) of wall time.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let state = jobs.handle(future_id).load().await?.state();
        if matches!(state, JobStatus::Completed { .. }) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "future job stayed {state:?} for 5s after manual clock advanced past its execute_at \
             during dispatch (poller parked on a stale relative sleep budget)"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    jobs.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_manual_clock_advance_during_dispatch_preserves_exact_deadline()
-> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let (clock, ctrl) = ClockHandle::manual();
    let t0 = clock.now();

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let resident_type = helpers::job_type("manual-clock-partial-resident");
    let future_type = helpers::job_type("manual-clock-partial-future");

    let future_id = JobId::new();
    {
        let mut seed_jobs = Jobs::init(
            JobSvcConfig::builder()
                .pool(pool.clone())
                .clock(clock.clone())
                .build()
                .unwrap(),
        )
        .await?;
        let resident_spawner = seed_jobs.add_initializer(GateOnInitInitializer {
            job_type: resident_type.clone(),
            entered: Mutex::new(None),
            release: Mutex::new(None),
        });
        let future_spawner = seed_jobs.add_initializer(InstantCompleteInitializer {
            job_type: future_type.clone(),
        });
        resident_spawner
            .spawn_at(JobId::new(), EmptyCfg, t0)
            .await?;
        future_spawner
            .spawn_at(future_id, EmptyCfg, t0 + chrono::Duration::seconds(60))
            .await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        seed_jobs.shutdown().await?;
    }

    let mut jobs = Jobs::init(
        JobSvcConfig::builder()
            .pool(pool.clone())
            .clock(clock.clone())
            .build()
            .unwrap(),
    )
    .await?;

    jobs.add_initializer(GateOnInitInitializer {
        job_type: resident_type,
        entered: Mutex::new(Some(entered_tx)),
        release: Mutex::new(Some(release_rx)),
    });
    jobs.add_initializer(InstantCompleteInitializer {
        job_type: future_type,
    });

    jobs.start_poll().await?;

    tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(10))).await??;

    // Advance PARTWAY (40s of 60s) during dispatch, then release dispatch.
    // The poller must arm its sleep for the remaining 20s (`t0 + 60s`), NOT
    // a stale 60s (`t0 + 100s`).
    ctrl.advance(Duration::from_secs(40)).await;
    let _ = release_tx.send(());

    // Give the poller a moment to park on the remaining 20s, then advance 21s
    // (total `t0 + 61s`). If it parked on `t0 + 100s`, this advance would miss
    // the wake and stall for 60s of wall time.
    tokio::time::sleep(Duration::from_millis(100)).await;
    ctrl.advance(Duration::from_secs(21)).await;

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let state = jobs.handle(future_id).load().await?.state();
        if matches!(state, JobStatus::Completed { .. }) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "future job stayed {state:?} for 5s after advancing to t0 + 61s \
             (poller overshot t0 + 60s deadline after partial advance during dispatch)"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    jobs.shutdown().await?;
    Ok(())
}
