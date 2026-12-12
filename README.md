# Job
[![Crates.io](https://img.shields.io/crates/v/job)](https://crates.io/crates/job)
[![Documentation](https://docs.rs/job/badge.svg)](https://docs.rs/job)
[![Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Unsafe Rust forbidden](https://img.shields.io/badge/unsafe-forbidden-success.svg)](https://github.com/rust-secure-code/safety-dance/)

An async / distributed job runner for Rust applications with Postgres backend.

Uses [sqlx](https://docs.rs/sqlx/latest/sqlx/) for interfacing with the DB.

## Features

- Async job execution with PostgreSQL backend
- Job scheduling and rescheduling
- Configurable retry logic with exponential backoff
- Built-in job tracking and monitoring
- Type-safe job spawning via `JobSpawner`

## Usage

Add this to your `Cargo.toml`:

```toml
[dependencies]
job = "0.1"
```

### Basic Example

```rust
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use job::*;

// Define your job configuration
#[derive(Debug, Serialize, Deserialize)]
struct MyJobConfig {
    delay_ms: u64,
}

// Define your initializer
struct MyJobInitializer;

impl JobInitializer for MyJobInitializer {
    type Config = MyJobConfig;

    fn job_type(&self) -> JobType {
        JobType::new("my_job")
    }

    fn init(&self, job: &Job) -> Result<Box<dyn JobRunner>, Box<dyn std::error::Error + Send + Sync>> {
        let config: MyJobConfig = job.config()?;
        Ok(Box::new(MyJobRunner { config }))
    }
}

// Define your runner
struct MyJobRunner {
    config: MyJobConfig,
}

#[async_trait]
impl JobRunner for MyJobRunner {
    async fn run(
        &self,
        _current_job: CurrentJob,
    ) -> Result<JobCompletion, Box<dyn std::error::Error + Send + Sync>> {
        // Simulate some work
        tokio::time::sleep(tokio::time::Duration::from_millis(self.config.delay_ms)).await;
        println!("Job completed!");
        
        Ok(JobCompletion::Complete)
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Connect to database (requires PostgreSQL with migrations applied)
    let pool = sqlx::PgPool::connect("postgresql://user:pass@localhost/db").await?;

    // Create Jobs service
    let config = JobSvcConfig::builder()
        .pg_con("postgresql://user:pass@localhost/db")
        // If you are using sqlx and already have a pool
        // .pool(pool)
        .build()
        .expect("Could not build JobSvcConfig");
    let mut jobs = Jobs::init(config).await?;
    
    // Register job type - returns a type-safe spawner
    let spawner: JobSpawner<MyJobConfig> = jobs.add_initializer(MyJobInitializer);
    
    // Start job processing
    // Must be called after all initializers have been added
    jobs.start_poll().await?;
    
    // Use the spawner to create jobs
    let job_config = MyJobConfig { delay_ms: 1000 };
    let job_id = JobId::new();
    let job = spawner.spawn(job_id, job_config).await?;
    
    // Do some other stuff...
    tokio::time::sleep(tokio::time::Duration::from_millis(5000)).await;

    // Check if its completed
    let job = jobs.find(job_id).await?;
    assert!(job.completed());
    
    Ok(())
}
```

### Resident Jobs

For a process-wide singleton that just keeps running — a poller, a periodic
sweep — register with `add_resident_initializer` and spawn with
`ResidentJobSpawner::spawn`. At most one job of the type EVER exists, and it
can never complete (only reschedule) — a `ResidentJobRunner` returns
`ResidentJobCompletion`, which has no `Complete` variant. `spawn` consumes
the spawner, enforcing at the type level that only one job of this type can
be created:

```rust
let cleanup_spawner = jobs.add_resident_initializer(CleanupInitializer);

// Consumes spawner - can't accidentally spawn twice
cleanup_spawner.spawn(CleanupConfig::default()).await?;
```

### Keyed Jobs

For at-most-one-LIVE-per-key semantics — respawnable once the current
generation finishes — register with `add_keyed_initializer` and spawn with
`KeyedJobSpawner::spawn`:

```rust
let shard_spawner = jobs.add_keyed_initializer(ShardListenerInitializer);

// One job per shard; re-spawning a live shard is a no-op that returns the
// existing job's handle. Once a shard's job goes terminal, spawning it
// again starts a new generation.
shard_spawner.spawn(format!("shard-{shard_id}"), ShardConfig { shard_id }).await?;
```

### Selective pause and graceful quiescence

Opt every worker sharing the database into `JobSvcConfig::builder().execution_control(true)`
before using `Jobs::execution_control()`. The default is off and keeps the existing
claim path. Apply the shipped `execution_control` migration as well as the setup migration.

`ExecutionControl::pause_in_op(op, allowed_types)` stops new claims database-wide,
except for the explicitly allowed infrastructure types (for example an outbox relay).
It does not abort running work. `status_in_op(op).is_quiesced()` is true only while
paused and no disallowed execution remains running. Queued work stays pending/parked,
without consuming failure attempts. `resume_in_op(op)` restores admission; workers
observe it in real time even when the application clock is frozen. All three methods
can share the application's maintenance transaction.

Normal polls, spawn-side short circuits, and completion-time recycling all read the
policy under a transaction-held shared row lock. Pause/resume updates take the
exclusive counterpart, so a completed pause cannot be overtaken by a stale claim.
The status read holds that same admission lock while counting running executions.
Do not include unrelated business work or job enqueues in the pause/resume transaction:
keep the exclusive control transaction short.

Finite runners finish normally. Long-lived runners cooperate: clone
`current_job.quiescence_signal()`, observe `signal.requested()` while idle or
`signal.is_requested()` at safe boundaries, finish the admitted batch, durably
checkpoint, and return `Ok(JobCompletion::RescheduleNow)` (or the resident equivalent).
Never cancel a batch in the middle or report a pause as an error. A runner that does
not cooperate keeps quiescence false; the service never force-aborts it to claim a
successful drain. Allowed infrastructure runners are not signaled.

Pausing is not shutdown: heartbeats, finalization, and database listeners remain
active, and the durable policy also applies to newly started workers. This is an
opt-in cluster protocol; an older or non-participating worker can ignore the policy,
so complete the worker rollout before a controller relies on quiescence.

### Parameterized Job Types

For cases where the job type is configured at runtime,
store the job type in your initializer:

```rust
struct TenantJobInitializer {
    job_type: JobType,
    tenant_id: String,
}

impl JobInitializer for TenantJobInitializer {
    type Config = TenantJobConfig;

    fn job_type(&self) -> JobType {
        self.job_type.clone()  // From instance, not hardcoded
    }

    fn init(&self, job: &Job) -> Result<Box<dyn JobRunner>, Box<dyn std::error::Error + Send + Sync>> {
        // ...
    }
}
```

### Setup

In order to use the jobs crate migrations need to run on Postgres to initialize the tables.
You can either let the library run them, copy them into your project or add them to your migrations via code.

Option 1.
Let the library run the migrations - this is useful when you are not using sqlx in the rest of your project.
To avoid compilation errors set `export SQLX_OFFLINE=true` in your dev shell.
```rust
let config = JobSvcConfig::builder()
    .pool(sqlx::PgPool::connect("postgresql://user:pass@localhost/db")
    // set to true by default when passing .pg_con("<con>") - false otherwise
    .exec_migration(true)
    .build()
    .expect("Could not build JobSvcConfig");
```

Option 2.
If you are using sqlx you can copy the migration file into your project:
```
cp ./migrations/20250904065521_job_setup.sql <path>/<to>/<your>/<project>/migrations/
```

> **Upgrading across the `job_waiters` release:** this file changed in place
> rather than gaining a second migration, so its checksum changed. `sqlx
> migrate run` against a database that applied the older copy will fail with a
> version-mismatch error. Re-copy the file **and** recreate the database —
> there is no in-place upgrade path.

Option 3.
You can also add the job migrations in code when you run your own migrations without copying the file:
```rust
use job::IncludeMigrations;
sqlx::migrate!().include_job_migrations().run(&pool).await?;
```

### Optional Features

#### `tokio-task-names`

Enables named tokio tasks for better debugging and observability. **This feature requires both the feature flag AND setting the `tokio_unstable` compiler flag.**

To enable this feature:

```toml
[dependencies]
job = { version = "0.1", features = ["tokio-task-names"] }
```

And in your `.cargo/config.toml`:

```toml
[build]
rustflags = ["--cfg", "tokio_unstable"]
```

**Important:** Both the feature flag AND the `tokio_unstable` cfg must be set. The feature alone will not enable task names - it requires the unstable tokio API which is only available with the compiler flag.

When fully enabled, all spawned tasks will have descriptive names like `job-poller-main-loop`, `job-{type}-{id}`, etc., which can be viewed in tokio-console and other diagnostic tools.

## Telemetry

`job` emits structured telemetry via [`tracing`](https://docs.rs/tracing) spans such as `job.poll_jobs`,
`job.fail_job`, and `job.complete_job`. `JobError` and a runner's own boxed error are both classified
through [`errlanes`](https://github.com/GaloyMoney/es-entity/tree/main/errlanes) lanes (`Transient`,
`Fatal`, or `Denied`), and `#[es_entity::errlanes::instrument]` records that classification as six span
fields -- `error`, `error.lane`, `error.code`, `error.level`, `exception.message`, and
`exception.type` -- plus `will_retry`, so you can stream the events into your existing observability
pipeline without wrapping the runner in additional logging.

A runner error is classified once, at the job boundary, by `Fault::classify`: a lane payload
anywhere in the error's `source()` chain wins; failing that, the first `sqlx::Error` in the chain is
read through errlanes' own table; failing both, it is reported as `Fatal(Dependency)` carrying the
whole `Display` chain, so an error from a runner that knows nothing of errlanes still surfaces as
something you can alert on rather than as nothing. Job is not an authorization boundary -- there is
no caller on the other end of a job to tell no -- so a `Denied` anywhere in the chain is narrowed
with `.narrow_denied()` into `Fatal(Denied)` on the spot: the span records `error.lane = "fatal"`,
`error.code = "denied"`, not `"denied"`/`"FORBIDDEN"`.

By default, a job captures the tracing context active when it is spawned. A deferred
producer can instead pass its serialized `es_entity::context::TracingContext` with
`JobSpec::new(id, config).tracing_context(producer_context)`. The override applies
to both `spawn_spec` and each item in `spawn_all`: mixed-producer batches retain
individual parents and tracestate without replacing bulk inserts with per-item
spawns. Specs without an override keep the default behavior. Deduplicated specs
do not replace the surviving job's producer context.

Claimed work is grouped under INFO `job.load_and_dispatch_claimed` (poll loop)
or `job.dispatch_reserved` (post-commit short circuit). These bounded spans
cover hydration and dispatch, link to producers once loaded, and never open on
idle polls. `job.poll_and_dispatch` and `job.keep_alive` remain DEBUG.
Executions still use the persisted producer as parent; multi-item
`job.execute_batch` spans remain independent roots with producer links.

## Retries: one curve, two bands

A runner's `Err(_)` always means "this attempt failed": the job is retried and **retrying never stops on
its own**. There is no attempt cap and no terminal-on-fatal. A job that hit a real bug keeps retrying on
the fatal band (never more than `max` apart); when the fix deploys, its next attempt succeeds.
Misclassifying a failure costs time, never liveness.

```text
attempt n:   1   2   3   4   5    6    7   8    9     10    11    12    13    14    15 …
delay:       1s  2s  4s  8s  16s  32s  1m  2m   4.3m  8.5m  17m   34m   1.1h  2.3h  4.6h  6h 6h …
             ├────────── transient band / WARN ───────────┤ ├────────── fatal band / ERROR ──────────▶
                                                     fatal_min = 512s
```

- **One backoff curve, two bands.** The failure's errlanes lane decides where the next retry *enters*
  the curve: a `Transient` enters at `transient_min` and climbs; a `Fatal` (including a narrowed `Denied`,
  a panic, and an unlaned error) enters at `fatal_min` and climbs. A transient streak whose delay reaches
  `fatal_min` is narrowed to `Fatal(Exhausted)` and continues on the same curve. A transient whose
  `is_congestion()` is true (`PoolTimeout` or `Congestion`) is rescheduled without spending an attempt --
  pool-wide pressure is no evidence that this particular job is broken.
- **The band is the operator contract.** The transient band logs at `WARN`; the fatal band logs at
  `ERROR`, meaning *a human needs to look*. Nothing else sets the level.
- **Only the job can end itself.** `Ok(JobCompletion::Complete…)` or `Ok(JobCompletion::Fail…)`. A
  `Fail` is terminal -- no retry, no revive -- and its reason is recorded on the job
  (`JobStatus::Failed { reason }`). Batched items end the same way with `BatchItemOutcome::Fail`;
  `BatchItemOutcome::Errored` means "this attempt failed, retry the item". Residents and subscribers are
  stream-bound and have no `Fail`.
- **No operator verbs.** Deploy the fix and wait at most `max`; a type that cannot afford `max` sets a
  lower one.

The [`RetrySettings`](https://docs.rs/job/latest/job/struct.RetrySettings.html) that you configure for each
[`JobInitializer`](https://docs.rs/job/latest/job/trait.JobInitializer.html) shape the curve:

- `backoff` is a [`Backoff`](https://docs.rs/job/latest/job/struct.Backoff.html): `transient_min`,
  `fatal_min`, `max` and `jitter_pct`, constructed with `Backoff::new` (which panics on
  `transient_min < fatal_min <= max` / `jitter_pct <= 100` violations) or the fallible
  `Backoff::try_new` for config-driven values. The default is `1s` / `512s` / `6h` / `20%`.
  `transient_min` must be at least 1 ms; a zero (or sub-millisecond) start would retry transients
  immediately and forever without ever reaching the fatal band.
- `attempt_reset_after_healthy_run` lets a job be considered healthy again once a single execution has run for at least that long before failing (measured on a monotonic clock over the run itself, so neither an application-clock advance nor scheduler latency can satisfy it); the dispatcher resets the reported attempt counter accordingly. `None` disables forgiveness, and the counter then only ever resets on a completion.
- Retries back off in **real time**, whatever clock the service was configured with. A retry is operational -- "the upstream was down, try again in 30s" means thirty real seconds -- so failure retries and pool-congestion reschedules are written and claimed against the wall clock, and come due even while a simulated application clock stands still (a demo sandbox whose seed has finished) or races (a seed advancing a day per second). Everything else stays on `JobSvcConfig::clock`: the rows and events a job writes while running, spawn deadlines, and a runner's own `Reschedule*` completions. The one switch is service-level, not per type: `JobSvcConfig::retry_schedule = RetrySchedule::AppClock` puts retry deadlines on the application clock too, for tests that drive a manual clock across a backoff to make a retry fire without waiting. The schedule governs both sides symmetrically -- the clock a retry deadline is written on and the "now" the poller compares wall-domain deadlines against -- so under `AppClock` the claim predicate is a single-clock range again and a simulated-clock harness (one that sits years behind real time, or races ahead of it) pays no per-poll cost for the gap between the two clocks. On a realtime clock the two schedules coincide and the setting has no effect.

The `job.fail_job` span reports `retry.band` (`transient` / `fatal`, the band of the *next* retry),
`retry.fatal_streak`, and `will_retry` (`true` on every `Err`); `error.level` is `WARN` in the transient
band and `ERROR` in the fatal band. A `Fail` verdict records `error.lane`, `error.code` and
`exception.message` on `job.conclude_failed` with `will_retry = false`. A pending job's
`JobStatus::Pending` carries the same `band` and its `last_error`.

Together these make the emitted telemetry reflect both the severity and cadence of retryable failures, which is especially helpful when wiring the crate into alerting systems.

## License

Licensed under the Apache License, Version 2.0.
