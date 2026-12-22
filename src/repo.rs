use std::collections::HashMap;

use sqlx::PgPool;

use es_entity::*;

use super::entity::*;
use crate::{
    JobId,
    error::JobFault,
    job_execution::{JobExecutionRow, JobExecutionState},
    snapshot::JobSnapshot,
};

const DEDUP_KEY_LOCK_CLASS: i32 = 1;

#[derive(EsRepo, Clone)]
#[es_repo(
    entity = "Job",
    id(source = caller),
    columns(
        job_type(ty = "JobType", update(persist = false)),
        unique_key(ty = "Option<String>", update(persist = false)),
        resident(ty = "bool", update(persist = false)),
        queue_id(ty = "Option<String>", update(persist = false)),
    ),
    persist_event_context = false
)]
pub struct JobRepo {
    pool: PgPool,
}

impl JobRepo {
    pub(super) fn new(pool: &PgPool) -> Self {
        Self { pool: pool.clone() }
    }

    /// The shared enforcement point of [`crate::JobSpec::dedup_key`] AND
    /// keyed spawn ([`crate::KeyedJobSpawner`]): acquire a transaction-scoped
    /// advisory lock per distinct `keys` entry, THEN report which are
    /// currently LIVE (any state -- the same live-window definition
    /// `idx_job_executions_job_type_unique_key` enforces) for `job_type`,
    /// each mapped to the id of the job holding it.
    ///
    /// The holder's id is what lets keyed spawn resolve a collision to a
    /// [`crate::JobHandle`] for the live job (its documented semantic) rather
    /// than dropping the spec the way `dedup_key` does; `dedup_key`'s callers
    /// just ignore the values.
    ///
    /// Locking BEFORE checking, rather than checking then locking, is what
    /// closes the race: a concurrent call for an overlapping key blocks at
    /// its own lock acquisition until this transaction commits or rolls
    /// back, so by the time it runs its own live-check, this call's rows (if
    /// any landed) are already visible. Held for the rest of `op`'s
    /// transaction (`pg_advisory_xact_lock`, released automatically at
    /// commit/rollback) -- this is why the caller must call this BEFORE
    /// creating any `jobs` row for a dedup-keyed spec, not after: a spec
    /// found live here must never get a `jobs` row at all (see
    /// `spawner.rs::spawn_all_in_op`), closing the "orphan `jobs` row with
    /// no execution row" risk for the common case (one call, or two calls in
    /// different transactions). `jobs` row without `job_executions` row is
    /// not itself a corrupt state -- it's exactly what a terminal keyed job
    /// looks like -- but an orphan of THIS kind would carry no terminal
    /// event either, and `load_snapshot_by_id`/`JobSnapshot::state()` both
    /// treat that combination as impossible (error/panic, never a false
    /// "Completed"), so avoiding its existence is the goal, not just
    /// avoiding a misread of it.
    ///
    /// Locked in SORTED key order (`ORDER BY` inside a `MATERIALIZED` CTE)
    /// so two calls racing over an overlapping key set always request their
    /// locks in the same global order -- the same deadlock-avoidance
    /// discipline `execution_hooks/insert.rs`'s `input` CTE and
    /// `lock_queue_occupants` already use for row locks, applied here to
    /// advisory locks instead.
    ///
    /// Whether this catches two calls sharing one `op` that both target the
    /// same key depends on WHEN the caller inserts its execution rows, and
    /// both callers insert inline:
    ///
    /// - `dedup_key` (`spawner.rs`) inserts inline through `ExecutionInsertHook`.
    /// - Keyed spawn (`keyed.rs`) inserts its execution rows INLINE, before
    ///   returning. A transaction sees its own uncommitted writes, so a
    ///   second `spawn_in_op`/`spawn_all_in_op` on the same `op` finds the
    ///   first call's row right here in the live-check and resolves to its
    ///   holder -- the same answer it would give across transactions, from
    ///   the same statement. That is precisely why keyed spawn does not use
    ///   the deferred hook; see `keyed.rs::KeyedJobSpawner::spawn_all_in_op`.
    ///
    /// Deliberately TWO statements, not one -- two single-statement designs
    /// were tried and both are unsafe:
    ///
    /// - `WHERE unique_key = ANY(SELECT key FROM locked)`: a semi-join
    ///   against an empty `job_executions` match set lets the planner prove
    ///   the subquery can never contribute a row and skip executing it
    ///   entirely (`EXPLAIN` shows `locked`/`ordered` as "never executed"),
    ///   silently skipping every lock whenever none of the requested keys
    ///   are already live -- precisely the common case this method exists
    ///   to protect.
    /// - `locked LEFT JOIN job_executions` (driving the join from the
    ///   locked/materialized side, so it can't be skipped the same way):
    ///   this DOES always execute the lock, but is unsafe for a different,
    ///   more fundamental reason -- under READ COMMITTED a single statement
    ///   takes ONE snapshot at statement START, before any in-statement lock
    ///   wait; a caller that blocks on the advisory lock and then unblocks
    ///   because the holder just committed still evaluates its `LEFT JOIN`
    ///   against the PRE-wait snapshot, so it never sees what the holder
    ///   just committed. Confirmed with two real concurrent sessions: A
    ///   holds the lock, sleeps, inserts, commits; B's single combined
    ///   statement blocks on A's lock, unblocks after A's commit, and its
    ///   `LEFT JOIN` still reports NULL for the just-committed key. Both
    ///   single-statement designs also independently reproduced AC5's
    ///   ruled-out statement-abort in `concurrent_bulk_spawn_same_dedup_key_exactly_one_lands`.
    ///
    /// Two statements is what makes this correct: the lock statement blocks
    /// until the holder's transaction ends, and the check statement -- a
    /// SEPARATE statement, hence a FRESH READ COMMITTED snapshot -- then
    /// correctly observes whatever that holder committed (or didn't).
    pub(super) async fn lock_and_check_live_keys_in_op(
        &self,
        op: &mut (impl es_entity::AtomicOperation + ?Sized),
        job_type: &JobType,
        keys: &[String],
    ) -> Result<HashMap<String, JobId>, JobFault> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        sqlx::query!(
            r#"
            WITH ordered AS MATERIALIZED (
                SELECT DISTINCT key FROM UNNEST($1::text[]) AS t(key) ORDER BY key
            )
            SELECT pg_advisory_xact_lock($2, hashtext(concat($3::text, ':', key)))
            FROM ordered
            "#,
            keys,
            DEDUP_KEY_LOCK_CLASS,
            job_type.as_str(),
        )
        .execute(op.as_executor())
        .await?;

        let live = sqlx::query!(
            r#"SELECT unique_key AS "unique_key!", id AS "id: JobId" FROM job_executions
               WHERE job_type = $1 AND unique_key = ANY($2)"#,
            job_type as &JobType,
            keys,
        )
        .fetch_all(op.as_executor())
        .await?;
        Ok(live.into_iter().map(|r| (r.unique_key, r.id)).collect())
    }

    /// Resolve the keyed singleton of `(job_type, key)`: the LIVE job if one
    /// exists, else the latest generation (for terminal read-back). `None`
    /// only when the key has never been spawned.
    ///
    /// A single read of `jobs`, no live/terminal branch: `jobs` accumulates
    /// one row per generation and is never deleted, and a new generation can
    /// only be created once the previous one is no longer LIVE (enforced by
    /// `idx_job_executions_job_type_unique_key`; a losing spawn rolls its
    /// `jobs` row back). So the newest generation IS the live one whenever any
    /// is live, and the latest-generation answer is correct either way.
    pub(super) async fn find_keyed(
        &self,
        job_type: &JobType,
        key: &str,
    ) -> Result<Option<Job>, JobFault> {
        // Concrete executor, not the `_in_op` twin: unspawnable (rust-lang/rust#100013).
        es_query!(
            "SELECT id, created_at FROM jobs WHERE job_type = $1 AND unique_key = $2 ORDER BY created_at DESC, id DESC LIMIT 1",
            job_type as &JobType,
            key,
        )
        .fetch_optional(&self.pool)
        .await
    }

    /// `_in_op` twin of [`Self::find_keyed`]: a single round trip, so it
    /// takes any [`es_entity::IntoOneTimeExecutor`] rather than requiring a
    /// commit-capable operation -- a pool reference (what [`Self::find_keyed`]
    /// passes) or an in-flight operation, for a caller that wants this read
    /// on the same connection/transaction as work it is already doing.
    pub(super) async fn find_keyed_in_op(
        &self,
        op: impl es_entity::IntoOneTimeExecutor<'_>,
        job_type: &JobType,
        key: &str,
    ) -> Result<Option<Job>, JobFault> {
        es_query!(
            "SELECT id, created_at FROM jobs WHERE job_type = $1 AND unique_key = $2 ORDER BY created_at DESC, id DESC LIMIT 1",
            job_type as &JobType,
            key,
        )
        .fetch_optional(op.into_executor())
        .await
    }

    /// Resolve the id of the resident job of `job_type`, if one exists.
    ///
    /// There is at most one, ever — enforced by `idx_jobs_job_type_resident`
    /// (migrations/20250904065521_job_setup.sql). `jobs` rows are never
    /// deleted, so this is a point-read on `jobs` itself, not `job_executions`.
    pub(super) async fn find_resident_id(
        &self,
        job_type: &JobType,
    ) -> Result<Option<JobId>, JobFault> {
        // Concrete executor, not the `_in_op` twin — see `find_keyed`.
        let id = sqlx::query_scalar!(
            r#"SELECT id AS "id: JobId" FROM jobs WHERE job_type = $1 AND resident"#,
            job_type as &JobType,
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(id)
    }

    /// `_in_op` twin of [`Self::find_resident_id`] -- see
    /// [`Self::find_keyed_in_op`] for why this takes an
    /// [`es_entity::IntoOneTimeExecutor`] rather than an `AtomicOperation`.
    pub(super) async fn find_resident_id_in_op(
        &self,
        op: impl es_entity::IntoOneTimeExecutor<'_>,
        job_type: &JobType,
    ) -> Result<Option<JobId>, JobFault> {
        let id = sqlx::query_scalar!(
            r#"SELECT id AS "id: JobId" FROM jobs WHERE job_type = $1 AND resident"#,
            job_type as &JobType,
        )
        .fetch_optional(op.into_executor())
        .await?;
        Ok(id)
    }

    /// `(unique_key, id)` of every keyed singleton of `job_type`, ordered by
    /// key — one entry per key, the live-or-latest generation. The entry
    /// point for [`Jobs::keyed_handles`](crate::Jobs::keyed_handles).
    ///
    /// `jobs` rows alone suffice here (no join against `job_executions`
    /// needed): a new generation can only be created after the prior one
    /// went terminal, so the latest generation by `created_at` is always the
    /// live one when a live one exists.
    pub(super) async fn list_keyed_ids_by_job_type(
        &self,
        job_type: &JobType,
    ) -> Result<Vec<(String, JobId)>, JobFault> {
        // Concrete executor, not the `_in_op` twin — see `find_keyed`.
        let rows = sqlx::query!(
            r#"
            SELECT DISTINCT ON (unique_key)
                unique_key AS "unique_key!", id AS "id: JobId"
            FROM jobs
            WHERE job_type = $1 AND unique_key IS NOT NULL
            ORDER BY unique_key, created_at DESC, id DESC
            "#,
            job_type as &JobType,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|r| (r.unique_key, r.id)).collect())
    }

    /// `_in_op` twin of [`Self::list_keyed_ids_by_job_type`] -- see
    /// [`Self::find_keyed_in_op`] for why this takes an
    /// [`es_entity::IntoOneTimeExecutor`] rather than an `AtomicOperation`.
    pub(super) async fn list_keyed_ids_by_job_type_in_op(
        &self,
        op: impl es_entity::IntoOneTimeExecutor<'_>,
        job_type: &JobType,
    ) -> Result<Vec<(String, JobId)>, JobFault> {
        let rows = sqlx::query!(
            r#"
            SELECT DISTINCT ON (unique_key)
                unique_key AS "unique_key!", id AS "id: JobId"
            FROM jobs
            WHERE job_type = $1 AND unique_key IS NOT NULL
            ORDER BY unique_key, created_at DESC, id DESC
            "#,
            job_type as &JobType,
        )
        .fetch_all(op.into_executor())
        .await?;
        Ok(rows.into_iter().map(|r| (r.unique_key, r.id)).collect())
    }

    /// Read only the committed `execution_state_json` for `id`. `Ok(None)` on
    /// a missing row or unset state.
    ///
    /// The cheap point-read behind [`JobHandle::execution_state`]; unlike
    /// [`load_snapshot_by_id`](Self::load_snapshot_by_id) it does not scan
    /// `job_events`, so it stays flat as retries grow the event log.
    ///
    /// Reads through the pool; see [`Self::execution_state_json_by_id_in_op`]
    /// for a caller that holds an op.
    pub(super) async fn execution_state_json_by_id(
        &self,
        id: JobId,
    ) -> Result<Option<serde_json::Value>, JobFault> {
        self.execution_state_json_by_id_in_op(&self.pool, id).await
    }

    /// `_in_op` twin of [`Self::execution_state_json_by_id`]: one statement,
    /// so any [`es_entity::IntoOneTimeExecutor`] (a pool reference or an
    /// in-flight operation) will do. Sees the executor's own uncommitted
    /// writes.
    pub(super) async fn execution_state_json_by_id_in_op(
        &self,
        op: impl es_entity::IntoOneTimeExecutor<'_>,
        id: JobId,
    ) -> Result<Option<serde_json::Value>, JobFault> {
        let row = sqlx::query!(
            r#"SELECT execution_state_json FROM job_execution_states WHERE id = $1"#,
            id as JobId,
        )
        .fetch_optional(op.into_executor())
        .await?;
        Ok(row.map(|r| r.execution_state_json))
    }

    /// Load a point-in-time [`JobSnapshot`] for `id` in a read-only op opened
    /// (and dropped, never committed) here. See
    /// [`Self::maybe_load_snapshot_by_id_in_op`] for what a snapshot is and
    /// the consistency rules it keeps.
    pub(super) async fn load_snapshot_by_id(&self, id: JobId) -> Result<JobSnapshot, JobFault> {
        let mut op = self.begin_op().await?;
        self.load_snapshot_by_id_in_op(&mut op, id).await
    }

    /// The counterpart of [`Self::load_snapshot_by_id`] for a caller that
    /// tolerates absence: `Ok(None)` rather than a `Fatal`-wrapped
    /// [`es_entity::NotFound`] when `id` names no job. Opens its own
    /// read-only op and drops it without a commit.
    pub(super) async fn maybe_load_snapshot_by_id(
        &self,
        id: JobId,
    ) -> Result<Option<JobSnapshot>, JobFault> {
        let mut op = self.begin_op().await?;
        self.maybe_load_snapshot_by_id_in_op(&mut op, id).await
    }

    /// `_in_op` twin of [`Self::load_snapshot_by_id`]: runs on the caller's
    /// `op`, so it sees that op's uncommitted writes. Maps an absent job to
    /// a `Fatal`-wrapped [`es_entity::NotFound`].
    pub(super) async fn load_snapshot_by_id_in_op(
        &self,
        op: &mut (impl es_entity::AtomicOperation + ?Sized),
        id: JobId,
    ) -> Result<JobSnapshot, JobFault> {
        self.maybe_load_snapshot_by_id_in_op(op, id)
            .await?
            .ok_or_else(|| es_entity::NotFound::new("Job", Some("id"), id.to_string()).into())
    }

    /// Load a point-in-time [`JobSnapshot`] for `id`: the execution row (if the
    /// job is still schedulable/running) paired with the durable entity, plus
    /// the execution state. `Ok(None)` when `id` names no job.
    ///
    /// Every statement runs on the caller's `op`; nothing is opened here, and
    /// the op is neither committed nor otherwise consumed. (The pool forms,
    /// [`Self::maybe_load_snapshot_by_id`] and friends, only open a read-only
    /// op, call this, and drop it.)
    ///
    /// The row and entity reads run on that one op, and the **entity is
    /// authoritative for terminal state**: once `JobCompleted` is appended the
    /// job is done and its execution row is logically gone, so if the entity
    /// is terminal the row is discarded here. This keeps the snapshot
    /// internally consistent even if a concurrent completion commits between
    /// the two statements under `READ COMMITTED` (which could otherwise
    /// return a live row alongside a terminal entity) — the snapshot never
    /// reports `Pending`/`Running` for a finished job.
    ///
    /// The execution state, however, is read independently of the row/status
    /// pairing above: a **keyed** job's state row is retained on terminal
    /// (`finalizer.rs`'s retains-state terminal delete), so once the entity is
    /// terminal this re-reads `job_execution_states` directly by id rather
    /// than reusing the (now stale/absent) value the row's join produced —
    /// otherwise a terminal keyed job's retained state would be
    /// unreachable through this path, even though it is still in the DB.
    pub(super) async fn maybe_load_snapshot_by_id_in_op(
        &self,
        op: &mut (impl es_entity::AtomicOperation + ?Sized),
        id: JobId,
    ) -> Result<Option<JobSnapshot>, JobFault> {
        let row = sqlx::query_as!(
            JobExecutionRow,
            r#"
            -- `parked` is a claim-time implementation detail: a parked row
            -- is a queued job blocked behind its queue's active row, which
            -- to every external caller just means "pending, not yet
            -- claimable". Masking it here keeps `JobExecutionState`/
            -- `JobStatus` a two-value public contract (`Pending`/`Running`).
            SELECT (CASE WHEN je.state = 'parked' THEN 'pending' ELSE je.state END)
                       AS "state!: JobExecutionState",
                   je.execute_at, je.attempt_index,
                   je.alive_at, cp.execution_state_json AS "execution_state_json?"
            FROM job_executions je
            LEFT JOIN job_execution_states cp ON cp.id = je.id
            WHERE je.id = $1
            "#,
            id as JobId,
        )
        .fetch_optional(op.as_executor())
        .await?;

        let Some(job) = self.maybe_find_by_id_in_op(&mut *op, id).await? else {
            return Ok(None);
        };

        let (row, execution_state_json) = if job.terminal_state().is_some() {
            // Terminal entity ⇒ the execution row is logically gone. Discard any
            // row a concurrent read caught mid-completion so the snapshot is
            // consistent (terminal status, no live-row-derived fields) — but
            // re-read the state directly, since a keyed job's row outlives
            // the execution row it was joined from above.
            let execution_state_json = sqlx::query_scalar!(
                r#"SELECT execution_state_json FROM job_execution_states WHERE id = $1"#,
                id as JobId,
            )
            .fetch_optional(op.as_executor())
            .await?;
            (None, execution_state_json)
        } else {
            // Non-terminal entity ⇒ a live execution row must exist. Its absence
            // would be a torn write — impossible, since the terminal DELETE and
            // the terminal events commit atomically (`src/dispatcher.rs`), so a
            // visible DELETE implies visible terminal events — surfaced rather
            // than silently returning a bogus snapshot.
            let Some(row) = row else {
                return Err(es_entity::errlanes::Fatal::invariant(format!(
                    "job {id} has no execution row but its entity is not terminal"
                ))
                .into());
            };
            let execution_state_json = row.execution_state_json.clone();
            (Some(row), execution_state_json)
        };

        Ok(Some(JobSnapshot::from_parts(
            job,
            row,
            execution_state_json,
        )))
    }

    /// Batched [`Self::maybe_load_snapshot_by_id_in_op`]: one snapshot per
    /// entry of `ids`, positionally aligned, `None` where `id` names no job.
    /// At most three statements whatever `ids.len()` is: the execution rows
    /// (`ANY($1)`), the entities (`find_all_in_op`), and, only if some entity
    /// is terminal, the retained execution states (`ANY($1)`).
    ///
    /// Every per-job consistency rule of the single read holds: the entity is
    /// authoritative for terminal state (a terminal job's row is discarded and
    /// its state re-read from `job_execution_states`), and a non-terminal job
    /// without a row is a `Fatal` invariant. Duplicate ids are queried once
    /// and each position gets its own snapshot.
    pub(super) async fn maybe_load_snapshots_by_ids_in_op(
        &self,
        op: &mut (impl es_entity::AtomicOperation + ?Sized),
        ids: &[JobId],
    ) -> Result<Vec<Option<JobSnapshot>>, JobFault> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut unique: Vec<JobId> = Vec::with_capacity(ids.len());
        let mut seen = std::collections::HashSet::with_capacity(ids.len());
        for id in ids {
            if seen.insert(*id) {
                unique.push(*id);
            }
        }
        let raw_ids: Vec<uuid::Uuid> = unique.iter().map(|id| uuid::Uuid::from(*id)).collect();

        let rows = sqlx::query!(
            r#"
            -- Same `parked` masking as the single-job read.
            SELECT je.id AS "id!: JobId",
                   (CASE WHEN je.state = 'parked' THEN 'pending' ELSE je.state END)
                       AS "state!: JobExecutionState",
                   je.execute_at, je.attempt_index AS "attempt_index!",
                   je.alive_at AS "alive_at!", cp.execution_state_json AS "execution_state_json?"
            FROM job_executions je
            LEFT JOIN job_execution_states cp ON cp.id = je.id
            WHERE je.id = ANY($1)
            "#,
            &raw_ids,
        )
        .fetch_all(op.as_executor())
        .await?;
        let mut rows: HashMap<JobId, JobExecutionRow> = rows
            .into_iter()
            .map(|r| {
                (
                    r.id,
                    JobExecutionRow {
                        state: r.state,
                        execute_at: r.execute_at,
                        attempt_index: r.attempt_index,
                        alive_at: r.alive_at,
                        execution_state_json: r.execution_state_json,
                    },
                )
            })
            .collect();

        let mut entities: HashMap<JobId, Job> =
            self.find_all_in_op::<Job>(&mut *op, &unique).await?;

        let terminal_ids: Vec<uuid::Uuid> = entities
            .iter()
            .filter(|(_, job)| job.terminal_state().is_some())
            .map(|(id, _)| uuid::Uuid::from(*id))
            .collect();
        let mut retained: HashMap<JobId, serde_json::Value> = if terminal_ids.is_empty() {
            HashMap::new()
        } else {
            sqlx::query!(
                r#"SELECT id AS "id: JobId", execution_state_json FROM job_execution_states WHERE id = ANY($1)"#,
                &terminal_ids,
            )
            .fetch_all(op.as_executor())
            .await?
            .into_iter()
            .map(|r| (r.id, r.execution_state_json))
            .collect()
        };

        // Resolve each distinct id once, then duplicate per position.
        let mut resolved: HashMap<JobId, Option<JobSnapshot>> =
            HashMap::with_capacity(unique.len());
        for id in &unique {
            let snapshot = match entities.remove(id) {
                None => None,
                Some(job) if job.terminal_state().is_some() => {
                    // Terminal entity ⇒ discard any row; the retained state
                    // is re-read by id (see the single-job read).
                    rows.remove(id);
                    Some(JobSnapshot::from_parts(job, None, retained.remove(id)))
                }
                Some(job) => {
                    let Some(row) = rows.remove(id) else {
                        return Err(es_entity::errlanes::Fatal::invariant(format!(
                            "job {id} has no execution row but its entity is not terminal"
                        ))
                        .into());
                    };
                    let execution_state_json = row.execution_state_json.clone();
                    Some(JobSnapshot::from_parts(
                        job,
                        Some(row),
                        execution_state_json,
                    ))
                }
            };
            resolved.insert(*id, snapshot);
        }

        Ok(ids
            .iter()
            .map(|id| {
                resolved
                    .get(id)
                    .and_then(|s| s.as_ref().map(JobSnapshot::duplicate))
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{JobError, JobRejection};
    use es_entity::errlanes::{Fail, FatalKind};

    pub async fn init_pool() -> anyhow::Result<sqlx::PgPool> {
        let pg_con = std::env::var("PG_CON").unwrap();
        let pool = sqlx::PgPool::connect(&pg_con).await?;
        Ok(pool)
    }

    /// Pins `ResidentJobSpawner::spawn`'s absolutely-unique enforcement:
    /// `idx_jobs_job_type_resident` (a dedicated boolean column — not the
    /// `unique_key` string column, so DB-level enforcement doesn't depend on
    /// a sentinel value) rejects a second `resident = true` row of one
    /// `job_type`, forever — unlike keyed rows (see
    /// `unique_per_job_type_and_key` below), there is no terminal/respawn
    /// escape hatch here.
    #[tokio::test]
    async fn resident_is_absolutely_unique() -> anyhow::Result<()> {
        let pool = init_pool().await?;
        let repo = JobRepo::new(&pool);
        let type_a = JobType::from_owned(uuid::Uuid::now_v7().to_string());
        let type_b = JobType::from_owned(uuid::Uuid::now_v7().to_string());

        let a_id = JobId::new();
        let new_job = NewJob::builder()
            .id(a_id)
            .resident(true)
            .job_type(type_a.clone())
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        repo.create(new_job).await?;

        // Same type, resident again: conflicts, even with a different id.
        let new_job = NewJob::builder()
            .id(JobId::new())
            .resident(true)
            .job_type(type_a.clone())
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        let raw = repo.create(new_job).await.err().expect("expected error");
        assert!(matches!(
            &raw,
            Fail::Rejected(JobConstraintViolation::IdxJobsJobTypeResident(_))
        ));
        // The resident spawner absorbs this before it ever lifts into
        // `JobError` -- see `ResidentJobSpawner::spawn` -- so a caller
        // reaching this instead never gets a rejection: it demotes to
        // `Fatal(Invariant)` via `JobRejection`'s `unhandled = fatal`.
        let lifted: JobError = raw.lift();
        match lifted {
            JobError::Fatal(f) => assert_eq!(f.kind, FatalKind::Invariant),
            other => panic!("expected Fatal(Invariant), got {other:?}"),
        }

        // Different type: ok, not a collision — the flag is per-type.
        let new_job = NewJob::builder()
            .id(JobId::new())
            .resident(true)
            .job_type(type_b)
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        repo.create(new_job).await?;

        // A non-resident job of the same type never collides with the
        // resident row (the index is partial: `WHERE resident`).
        let new_job = NewJob::builder()
            .id(JobId::new())
            .job_type(type_a)
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        repo.create(new_job).await?;

        Ok(())
    }

    /// `jobs` does not enforce per-arbitrary-key uniqueness — it
    /// accumulates one row per generation
    /// of a keyed singleton, and liveness enforcement moved to
    /// `job_executions` (`idx_job_executions_job_type_unique_key`, see
    /// `migrations/20250904065521_job_setup.sql`). The absolutely-unique
    /// `resident` slot (`ResidentJobSpawner::spawn`) is unaffected by this —
    /// see `resident_is_absolutely_unique` above. This test pins both
    /// halves of the ordinary-key story: (a) two `jobs` rows for one
    /// arbitrary key coexist fine (the generation model), and (b) a second
    /// LIVE `job_executions` row for one `(job_type, unique_key)` conflicts
    /// on that index by name, while a second row inserted after the first
    /// goes terminal (its row deleted, mirroring `dispatcher.rs`'s
    /// completion path) succeeds.
    #[tokio::test]
    async fn unique_per_job_type_and_key() -> anyhow::Result<()> {
        let pool = init_pool().await?;
        let repo = JobRepo::new(&pool);
        let type_a = JobType::from_owned(uuid::Uuid::now_v7().to_string());
        let type_b = JobType::from_owned(uuid::Uuid::now_v7().to_string());
        let type_c = JobType::from_owned(uuid::Uuid::now_v7().to_string());

        let a_id = JobId::new();
        let new_job = NewJob::builder()
            .id(a_id)
            .unique_key("k1")
            .job_type(type_a.clone())
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        repo.create(new_job).await?;

        // Same type, same key: `jobs` itself no longer conflicts — a second
        // generation is an ordinary row.
        let new_job = NewJob::builder()
            .id(JobId::new())
            .unique_key("k1")
            .job_type(type_a.clone())
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        repo.create(new_job).await?;

        // Same type, different key: ok, not a collision.
        let new_job = NewJob::builder()
            .id(JobId::new())
            .unique_key("k2")
            .job_type(type_a.clone())
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        repo.create(new_job).await?;

        // Same id (regardless of key/type): a primary-key collision, not a
        // unique-key collision.
        let new_job = NewJob::builder()
            .id(a_id)
            .unique_key("k3")
            .job_type(type_a.clone())
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        let err: JobError = repo
            .create(new_job)
            .await
            .err()
            .expect("expected error")
            .lift();
        assert!(matches!(
            err,
            JobError::Rejected(JobRejection::DuplicateId(_))
        ));

        // Different type, same key: ok — the key namespace is per-type.
        let new_job = NewJob::builder()
            .id(JobId::new())
            .unique_key("k1")
            .job_type(type_b)
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        repo.create(new_job).await?;

        // Keyless jobs of one type: never collide with each other or with a
        // keyed job of the same type (`unique_key IS NULL` is outside the
        // partial index).
        let new_job = NewJob::builder()
            .id(JobId::new())
            .job_type(type_c.clone())
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        repo.create(new_job).await?;
        let new_job = NewJob::builder()
            .id(JobId::new())
            .job_type(type_c.clone())
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        repo.create(new_job).await?;
        let new_job = NewJob::builder()
            .id(a_id)
            .job_type(type_c)
            .config(serde_json::json!({}))
            .schedule_at(chrono::Utc::now())
            .build()?;
        let err: JobError = repo
            .create(new_job)
            .await
            .err()
            .expect("expected error")
            .lift();
        assert!(matches!(
            err,
            JobError::Rejected(JobRejection::DuplicateId(_))
        ));

        // -- `job_executions`-level liveness enforcement (the new invariant) --
        let type_d = JobType::from_owned(uuid::Uuid::now_v7().to_string());

        let live_id = uuid::Uuid::now_v7();
        sqlx::query!(
            "INSERT INTO jobs (id, unique_key, job_type) VALUES ($1, $2, $3)",
            live_id,
            "k-live",
            &type_d as &JobType,
        )
        .execute(&pool)
        .await?;
        sqlx::query!(
            r#"INSERT INTO job_executions (id, job_type, unique_key, alive_at, created_at)
               VALUES ($1, $2, $3, NOW(), NOW())"#,
            live_id,
            &type_d as &JobType,
            "k-live",
        )
        .execute(&pool)
        .await?;

        // A second LIVE execution of the same `(job_type, unique_key)` conflicts.
        let other_id = uuid::Uuid::now_v7();
        sqlx::query!(
            "INSERT INTO jobs (id, unique_key, job_type) VALUES ($1, $2, $3)",
            other_id,
            "k-live",
            &type_d as &JobType,
        )
        .execute(&pool)
        .await?;
        let conflict = sqlx::query!(
            r#"INSERT INTO job_executions (id, job_type, unique_key, alive_at, created_at)
               VALUES ($1, $2, $3, NOW(), NOW())"#,
            other_id,
            &type_d as &JobType,
            "k-live",
        )
        .execute(&pool)
        .await
        .expect_err("second live execution of the same key must conflict");
        assert_eq!(
            conflict.as_database_error().and_then(|d| d.constraint()),
            Some("idx_job_executions_job_type_unique_key")
        );

        // Once the first generation's execution goes terminal (row deleted,
        // mirroring `dispatcher.rs`'s completion path), the key is
        // respawnable — a second row for the same key now succeeds.
        sqlx::query!("DELETE FROM job_executions WHERE id = $1", live_id)
            .execute(&pool)
            .await?;
        sqlx::query!(
            r#"INSERT INTO job_executions (id, job_type, unique_key, alive_at, created_at)
               VALUES ($1, $2, $3, NOW(), NOW())"#,
            other_id,
            &type_d as &JobType,
            "k-live",
        )
        .execute(&pool)
        .await?;

        Ok(())
    }
}
