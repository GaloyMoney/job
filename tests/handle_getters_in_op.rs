//! `_in_op` twins of the handle-getters that do a DB read to resolve a
//! handle (`Jobs::keyed_handle`, `Jobs::keyed_handles`,
//! `Jobs::resident_handle`): each takes any `es_entity::IntoOneTimeExecutor`
//! (a pool reference, or an in-flight operation) instead of always reading
//! through the pool.
//!
//! The snapshot reads have twins too: `JobHandle::load_in_op`,
//! `maybe_load_in_op`, `execution_state_in_op` and
//! `JobHandles::load_all_in_op` / `maybe_load_all_in_op`, which run every
//! statement on the caller's op (the batch ones in at most three, whatever
//! the number of handles).
//!
//! `Jobs::handle`/`Jobs::handles` are deliberately not given `_in_op` twins:
//! they mint a handle in memory with no I/O at all (see their own doc
//! comments), so there is no executor for an `_in_op` variant to use.
//!
//! The property under test is the same for every twin, and it is the whole
//! point of taking `IntoOneTimeExecutor` rather than defaulting to the pool
//! internally: the `_in_op` read genuinely runs on the SAME connection the
//! caller is transacting on, so it sees that transaction's own uncommitted
//! writes, which a pool-based read (a separate connection, READ COMMITTED)
//! cannot. Proven directly rather than assumed: read via the pool first
//! (must miss), read via the op (must hit), commit, read via the pool again
//! (must hit).
//!
//! Each test also pins `JobHandle::created()` on the `_in_op` read: `false`,
//! same as every other lookup path in `JobHandle::created`'s doc table --
//! these are lookups, not spawns, so nothing was created by the call that
//! produced the handle.

mod helpers;

use async_trait::async_trait;
use es_entity::AtomicOperation;
use job::{
    CurrentJob, Job, JobCompletion, JobId, JobSvcConfig, JobType, Jobs, KeyedJobInitializer,
    KeyedJobSpawner,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Cfg;

struct Idle;

#[async_trait]
impl job::JobRunner for Idle {
    async fn run(
        &self,
        _: CurrentJob,
    ) -> Result<JobCompletion, Box<dyn std::error::Error + Send + Sync>> {
        Ok(JobCompletion::Complete)
    }
}

struct Init {
    job_type: JobType,
}

impl KeyedJobInitializer for Init {
    type Config = Cfg;

    fn job_type(&self) -> JobType {
        self.job_type.clone()
    }

    fn init(
        &self,
        _: &Job,
        _: KeyedJobSpawner<Self::Config>,
    ) -> Result<Box<dyn job::JobRunner>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Box::new(Idle))
    }
}

/// `keyed_handle_in_op` sees a keyed spawn made earlier in the SAME
/// uncommitted operation; `keyed_handle` (pool-based) does not, until that
/// operation commits.
#[tokio::test]
async fn keyed_handle_in_op_sees_its_own_uncommitted_transaction() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool.clone()).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type("handle-in-op-keyed");
    let spawner = jobs.add_keyed_initializer(Init {
        job_type: job_type.clone(),
    });

    let mut op = es_entity::DbOp::init(&pool).await?;
    let spawned = spawner.spawn_in_op(&mut op, "k", Cfg).await?;

    assert!(
        jobs.keyed_handle(job_type.clone(), "k").await?.is_none(),
        "a pool-based read must not see the still-open transaction's write"
    );
    let seen_in_op = jobs
        .keyed_handle_in_op(&mut op, job_type.clone(), "k")
        .await?
        .expect("the in-op read must see its own transaction's uncommitted write");
    assert_eq!(seen_in_op.id(), spawned.id());
    assert!(
        !seen_in_op.created(),
        "a lookup handle must report created() == false, same as every other lookup path"
    );

    op.commit().await?;

    let seen_after_commit = jobs
        .keyed_handle(job_type.clone(), "k")
        .await?
        .expect("now committed, the pool-based read must see it too");
    assert_eq!(seen_after_commit.id(), spawned.id());

    jobs.shutdown().await?;
    Ok(())
}

/// Same property, for the list form: `keyed_handles_in_op` sees an
/// uncommitted spawn from the same operation; `keyed_handles` does not until
/// it commits.
#[tokio::test]
async fn keyed_handles_in_op_sees_its_own_uncommitted_transaction() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool.clone()).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type("handle-in-op-keyed-list");
    let spawner = jobs.add_keyed_initializer(Init {
        job_type: job_type.clone(),
    });

    let mut op = es_entity::DbOp::init(&pool).await?;
    let spawned = spawner.spawn_in_op(&mut op, "k", Cfg).await?;

    let before = jobs.keyed_handles(job_type.clone()).await?;
    assert!(
        before.is_empty(),
        "a pool-based read must not see the still-open transaction's write"
    );

    let in_op = jobs.keyed_handles_in_op(&mut op, job_type.clone()).await?;
    assert_eq!(in_op.len(), 1);
    assert_eq!(in_op[0].id(), spawned.id());
    assert!(
        !in_op[0].created(),
        "a lookup handle must report created() == false, same as every other lookup path"
    );

    op.commit().await?;

    let after = jobs.keyed_handles(job_type.clone()).await?;
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].id(), spawned.id());

    jobs.shutdown().await?;
    Ok(())
}

/// Same property for `resident_handle_in_op`. There is no in-op resident
/// spawn to exercise (`ResidentJobSpawner::spawn` always commits its own
/// operation), so the row is written by hand inside an open op, matching
/// exactly the shape a real resident spawn leaves in `jobs`
/// (`id`, `job_type`, `resident = true`).
#[tokio::test]
async fn resident_handle_in_op_sees_its_own_uncommitted_transaction() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool.clone()).build().unwrap();
    let jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type("handle-in-op-resident");
    let id = JobId::new();

    let mut op = es_entity::DbOp::init(&pool).await?;
    sqlx::query("INSERT INTO jobs (id, job_type, resident) VALUES ($1, $2, true)")
        .bind(uuid::Uuid::from(id))
        .bind(job_type.as_str())
        .execute(op.as_executor())
        .await?;

    assert!(
        jobs.resident_handle(job_type.clone()).await?.is_none(),
        "a pool-based read must not see the still-open transaction's write"
    );
    let seen_in_op = jobs
        .resident_handle_in_op(&mut op, job_type.clone())
        .await?
        .expect("the in-op read must see its own transaction's uncommitted write");
    assert_eq!(seen_in_op.id(), id);
    assert!(
        !seen_in_op.created(),
        "a lookup handle must report created() == false, same as every other lookup path"
    );

    op.commit().await?;

    let seen_after_commit = jobs
        .resident_handle(job_type.clone())
        .await?
        .expect("now committed, the pool-based read must see it too");
    assert_eq!(seen_after_commit.id(), id);

    Ok(())
}

// -- Snapshot reads: `load_in_op`, `maybe_load_in_op`, `load_all_in_op`,
// `maybe_load_all_in_op` and `execution_state_in_op`. These run every
// statement on the caller's op, so the same three-step proof applies: the
// pool form misses, the op form hits, and after the commit the pool form hits.

use es_entity::errlanes::Fault;
use job::{JobHandle, JobStatus, KeyedJobSpec};
use std::error::Error as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct StateJson {
    seen: u32,
}

/// Completes at once, leaving `StateJson { seen: 7 }` behind; `StateInit`
/// retains it across the terminal transition (`inherits_state`).
struct StateRunner;

#[async_trait]
impl job::JobRunner for StateRunner {
    async fn run(
        &self,
        mut current_job: CurrentJob,
    ) -> Result<JobCompletion, Box<dyn std::error::Error + Send + Sync>> {
        current_job
            .update_execution_state(StateJson { seen: 7 })
            .await?;
        Ok(JobCompletion::Complete)
    }
}

struct StateInit {
    job_type: JobType,
}

impl KeyedJobInitializer for StateInit {
    type Config = Cfg;

    fn job_type(&self) -> JobType {
        self.job_type.clone()
    }

    fn inherits_state(&self) -> bool {
        true
    }

    fn init(
        &self,
        _: &Job,
        _: KeyedJobSpawner<Self::Config>,
    ) -> Result<Box<dyn job::JobRunner>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Box::new(StateRunner))
    }
}

fn far_future() -> chrono::DateTime<chrono::Utc> {
    chrono::Utc::now() + chrono::Duration::hours(1)
}

fn assert_not_found(err: &job::JobFault) {
    let Fault::Fatal(fatal) = err else {
        panic!("expected a Fatal, got {err:?}");
    };
    let mut source = fatal.source();
    while let Some(s) = source {
        if s.downcast_ref::<es_entity::NotFound>().is_some() {
            return;
        }
        source = s.source();
    }
    panic!("no es_entity::NotFound in the Fatal's source chain: {fatal:?}");
}

/// T1 + T7: `load_in_op` sees a job spawned in the same op, `load` (pool)
/// does not until commit, and the op is still usable afterwards.
#[tokio::test]
async fn load_in_op_sees_its_own_uncommitted_transaction() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool.clone()).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type("handle-in-op-load");
    let spawner = jobs.add_keyed_initializer(Init {
        job_type: job_type.clone(),
    });

    let mut op = es_entity::DbOp::init(&pool).await?;
    let spawned = spawner
        .spawn_all_in_op(
            &mut op,
            vec![KeyedJobSpec::new("k", Cfg).schedule_at(far_future())],
        )
        .await?;
    let handle = &spawned[0];

    assert!(
        handle.load().await.is_err(),
        "a pool-based load must not see the still-open transaction's write"
    );
    let snapshot = handle.load_in_op(&mut op).await?;
    assert!(matches!(snapshot.state(), JobStatus::Pending { .. }));
    assert_eq!(snapshot.job().id, handle.id());

    // T7: the op is still usable and commits.
    sqlx::query("SELECT 1").execute(op.as_executor()).await?;
    op.commit().await?;

    let after = handle.load().await?;
    assert!(matches!(after.state(), JobStatus::Pending { .. }));

    jobs.shutdown().await?;
    Ok(())
}

/// T2: `maybe_load_in_op` is `None` for an unknown id, `Some` for a job
/// spawned in the op (which `maybe_load` on the pool cannot yet see).
#[tokio::test]
async fn maybe_load_in_op_sees_its_own_uncommitted_transaction() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool.clone()).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type("handle-in-op-maybe-load");
    let spawner = jobs.add_keyed_initializer(Init {
        job_type: job_type.clone(),
    });

    let mut op = es_entity::DbOp::init(&pool).await?;
    let spawned = spawner
        .spawn_all_in_op(
            &mut op,
            vec![KeyedJobSpec::new("k", Cfg).schedule_at(far_future())],
        )
        .await?;
    let handle = &spawned[0];

    assert!(handle.maybe_load().await?.is_none());
    assert!(handle.maybe_load_in_op(&mut op).await?.is_some());
    let unknown = jobs.handle(JobId::new());
    assert!(unknown.maybe_load_in_op(&mut op).await?.is_none());

    sqlx::query("SELECT 1").execute(op.as_executor()).await?;
    op.commit().await?;
    assert!(handle.maybe_load().await?.is_some());

    jobs.shutdown().await?;
    Ok(())
}

/// T3 + T7: a mix of a job spawned in the op, a committed pending job and a
/// committed terminal keyed job. Positions align, the terminal job reports a
/// terminal status with no row, and its retained execution state comes back.
#[tokio::test]
async fn load_all_in_op_aligns_a_mix_of_uncommitted_pending_and_terminal() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool.clone()).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type("handle-in-op-load-all");
    let spawner = jobs.add_keyed_initializer(StateInit {
        job_type: job_type.clone(),
    });
    jobs.start_poll().await?;

    let done = spawner.spawn("done", Cfg).await?;
    let outcome = done.await_completion(Duration::from_secs(30)).await?;
    assert_eq!(outcome.state(), job::JobTerminalState::Completed);
    let pending = spawner
        .spawn_all(vec![
            KeyedJobSpec::new("later", Cfg).schedule_at(far_future()),
        ])
        .await?;

    let mut op = es_entity::DbOp::init(&pool).await?;
    let fresh = spawner
        .spawn_all_in_op(
            &mut op,
            vec![KeyedJobSpec::new("fresh", Cfg).schedule_at(far_future())],
        )
        .await?;

    let handles: job::JobHandles = vec![fresh[0].clone(), pending[0].clone(), done.clone()]
        .into_iter()
        .collect();

    assert!(
        handles.load_all().await.is_err(),
        "a pool-based load_all must not see the uncommitted job"
    );
    let snapshots = handles.load_all_in_op(&mut op).await?;
    assert_eq!(snapshots.len(), 3);
    assert_eq!(snapshots[0].job().id, fresh[0].id());
    assert_eq!(snapshots[1].job().id, pending[0].id());
    assert_eq!(snapshots[2].job().id, done.id());
    assert!(matches!(snapshots[0].state(), JobStatus::Pending { .. }));
    assert!(matches!(snapshots[1].state(), JobStatus::Pending { .. }));
    assert!(matches!(snapshots[2].state(), JobStatus::Completed { .. }));
    assert!(
        snapshots[2].next_run().is_none(),
        "a terminal job has no row"
    );
    assert_eq!(
        snapshots[2].execution_state::<StateJson>()?,
        Some(StateJson { seen: 7 }),
        "a terminal keyed job's retained state is returned"
    );

    // T7: the op survives the batched read.
    sqlx::query("SELECT 1").execute(op.as_executor()).await?;
    op.commit().await?;

    let after = handles.load_all().await?;
    assert_eq!(after.len(), 3);
    assert_eq!(after[0].job().id, fresh[0].id());

    jobs.shutdown().await?;
    Ok(())
}

/// T4: `maybe_load_all_in_op` over an unknown id and a duplicate id: `None`
/// at the unknown position, the same snapshot at both duplicate positions.
#[tokio::test]
async fn maybe_load_all_in_op_handles_unknown_and_duplicate_ids() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool.clone()).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type("handle-in-op-maybe-load-all");
    let spawner = jobs.add_keyed_initializer(Init {
        job_type: job_type.clone(),
    });

    let mut op = es_entity::DbOp::init(&pool).await?;
    let spawned = spawner
        .spawn_all_in_op(
            &mut op,
            vec![KeyedJobSpec::new("k", Cfg).schedule_at(far_future())],
        )
        .await?;
    let id = spawned[0].id();
    let unknown = JobId::new();

    let handles = jobs.handles([id, unknown, id]);
    let snapshots = handles.maybe_load_all_in_op(&mut op).await?;
    assert_eq!(snapshots.len(), 3);
    assert_eq!(snapshots[0].as_ref().map(|s| s.job().id), Some(id));
    assert!(snapshots[1].is_none());
    assert_eq!(snapshots[2].as_ref().map(|s| s.job().id), Some(id));

    op.commit().await?;
    jobs.shutdown().await?;
    Ok(())
}

/// T5: `load_all_in_op` with an unknown id fails the whole call with a
/// `Fatal` whose source is `es_entity::NotFound`.
#[tokio::test]
async fn load_all_in_op_with_an_unknown_id_is_fatal_not_found() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool.clone()).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type("handle-in-op-load-all-missing");
    let spawner = jobs.add_keyed_initializer(Init {
        job_type: job_type.clone(),
    });

    let mut op = es_entity::DbOp::init(&pool).await?;
    let spawned = spawner
        .spawn_all_in_op(
            &mut op,
            vec![KeyedJobSpec::new("k", Cfg).schedule_at(far_future())],
        )
        .await?;

    let handles = jobs.handles([spawned[0].id(), JobId::new()]);
    let err = handles
        .load_all_in_op(&mut op)
        .await
        .err()
        .expect("an unknown id fails the whole call");
    assert_not_found(&err);

    // The single read agrees on the error shape.
    let err = jobs
        .handle(JobId::new())
        .load_in_op(&mut op)
        .await
        .err()
        .expect("an unknown id is not found");
    assert_not_found(&err);

    op.commit().await?;
    jobs.shutdown().await?;
    Ok(())
}

/// T6 + T7: `execution_state_in_op` sees state written in the same op; the
/// pool form does not until commit.
#[tokio::test]
async fn execution_state_in_op_sees_its_own_uncommitted_transaction() -> anyhow::Result<()> {
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool.clone()).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type("handle-in-op-exec-state");
    let spawner = jobs.add_keyed_initializer(Init {
        job_type: job_type.clone(),
    });

    let mut op = es_entity::DbOp::init(&pool).await?;
    let spawned = spawner
        .spawn_all_in_op(
            &mut op,
            vec![KeyedJobSpec::new("k", Cfg).schedule_at(far_future())],
        )
        .await?;
    let handle = &spawned[0];
    sqlx::query("INSERT INTO job_execution_states (id, execution_state_json) VALUES ($1, $2)")
        .bind(uuid::Uuid::from(handle.id()))
        .bind(serde_json::json!({ "seen": 3 }))
        .execute(op.as_executor())
        .await?;

    assert_eq!(handle.execution_state::<StateJson>().await?, None);
    assert_eq!(
        handle.execution_state_in_op::<StateJson>(&mut op).await?,
        Some(StateJson { seen: 3 })
    );
    // Still usable (T7), and a pool reference is accepted too.
    assert_eq!(
        handle.execution_state_in_op::<StateJson>(&pool).await?,
        None
    );
    op.commit().await?;
    assert_eq!(
        handle.execution_state::<StateJson>().await?,
        Some(StateJson { seen: 3 })
    );

    jobs.shutdown().await?;
    Ok(())
}

/// Counts `sqlx::query` tracing events: one per statement sqlx runs.
#[derive(Clone, Default)]
struct StatementCounter(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for StatementCounter {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "sqlx::query" {
            // sqlx introspects `pg_type` once per connection the first time a
            // statement needs a type it has not seen; that is connection
            // warm-up, not a statement of the measured call.
            struct IsTypeLookup(bool);
            impl tracing::field::Visit for IsTypeLookup {
                fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
                    if f.name() == "db.statement" && format!("{v:?}").contains("pg_type.oid") {
                        self.0 = true;
                    }
                }
            }
            let mut lookup = IsTypeLookup(false);
            event.record(&mut lookup);
            if !lookup.0 {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
}

/// T8: `load_all_in_op` and `load_all` issue the same, N-independent number
/// of statements (at most 3) for 1 and for 50 handles. The runtime is
/// current-thread and the poller is never started, so the thread-local
/// subscriber sees every statement the measured call issues and no others.
#[tokio::test]
async fn load_all_issues_a_constant_number_of_statements() -> anyhow::Result<()> {
    use tracing_subscriber::layer::SubscriberExt;

    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool.clone()).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type("handle-in-op-statement-count");
    let spawner = jobs.add_keyed_initializer(Init {
        job_type: job_type.clone(),
    });
    let specs = (0..50)
        .map(|i| KeyedJobSpec::new(format!("k{i}"), Cfg).schedule_at(far_future()))
        .collect();
    let spawned = spawner.spawn_all(specs).await?;
    let all: Vec<JobHandle> = spawned.into_iter().collect();

    // Warm the pool's connections (per-connection type introspection) before
    // counting, so only the measured calls' own statements are seen.
    for _ in 0..3 {
        let warm: job::JobHandles = all.iter().cloned().collect();
        let mut op = es_entity::DbOp::init(&pool).await?;
        warm.load_all_in_op(&mut op).await?;
        drop(op);
        warm.load_all().await?;
    }

    let counter = StatementCounter::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(counter.clone()));

    let mut measured = Vec::new();
    for n in [1usize, 50] {
        let handles: job::JobHandles = all[..n].iter().cloned().collect();

        let before = counter.0.load(Ordering::SeqCst);
        let mut op = es_entity::DbOp::init(&pool).await?;
        let in_op = handles.load_all_in_op(&mut op).await?;
        drop(op);
        let in_op_count = counter.0.load(Ordering::SeqCst) - before;

        let before = counter.0.load(Ordering::SeqCst);
        let pooled = handles.load_all().await?;
        let pool_count = counter.0.load(Ordering::SeqCst) - before;

        assert_eq!(in_op.len(), n);
        assert_eq!(pooled.len(), n);
        eprintln!("T8 handles={n} load_all_in_op={in_op_count} load_all={pool_count}");
        measured.push((n, in_op_count, pool_count));
    }
    for (n, in_op_count, pool_count) in &measured {
        assert!(
            *in_op_count > 0 && *in_op_count <= 3,
            "load_all_in_op over {n} handles issued {in_op_count} statements, expected 1..=3"
        );
        assert_eq!(
            in_op_count, pool_count,
            "load_all must issue the same number of statements as load_all_in_op ({n} handles)"
        );
    }
    assert_eq!(
        measured[0].1, measured[1].1,
        "statement count must not grow with N"
    );

    drop(_guard);
    jobs.shutdown().await?;
    Ok(())
}
