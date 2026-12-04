//! Live-PG proof that tracing context survives job persistence and reaches the
//! dispatcher span: a singleton adopts its producer as parent, while a
//! multi-item batch links every producer without inventing a single parent.

mod helpers;

use async_trait::async_trait;
use job::{
    BatchedJobInitializer, BatchedJobRunner, CurrentBatchedJob, CurrentJob, Job,
    JobBatchCompletion, JobCompletion, JobId, JobInitializer, JobRunner, JobSpawner, JobSpec,
    JobSvcConfig, JobTerminalState, JobType, Jobs,
};
use opentelemetry::{
    Context,
    trace::{
        SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, TracerProvider,
    },
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, time::Duration};
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::{filter::LevelFilter, layer::SubscriberExt};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct NoopConfig;

struct NoopInitializer {
    job_type: JobType,
    short_circuit: bool,
}

impl BatchedJobInitializer for NoopInitializer {
    type Config = NoopConfig;

    fn short_circuit(&self) -> bool {
        self.short_circuit
    }

    fn job_type(&self) -> JobType {
        self.job_type.clone()
    }

    fn init(
        &self,
        _: JobSpawner<Self::Config>,
    ) -> Result<
        Box<dyn BatchedJobRunner<Config = Self::Config>>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        Ok(Box::new(NoopRunner))
    }
}

struct NoopRunner;

struct PlainJobInitializer {
    job_type: JobType,
    short_circuit: bool,
}

impl JobInitializer for PlainJobInitializer {
    type Config = NoopConfig;

    fn short_circuit(&self) -> bool {
        self.short_circuit
    }

    fn job_type(&self) -> JobType {
        self.job_type.clone()
    }

    fn init(
        &self,
        _: &Job,
        _: JobSpawner<Self::Config>,
    ) -> Result<Box<dyn JobRunner>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Box::new(PlainJobRunner))
    }
}

struct PlainJobRunner;

#[async_trait]
impl JobRunner for PlainJobRunner {
    async fn run(
        &self,
        _: CurrentJob,
    ) -> Result<JobCompletion, Box<dyn std::error::Error + Send + Sync>> {
        Ok(JobCompletion::Complete)
    }
}

#[async_trait]
impl BatchedJobRunner for NoopRunner {
    type Config = NoopConfig;

    async fn run_batch(
        &self,
        _: CurrentBatchedJob<Self::Config>,
    ) -> Result<JobBatchCompletion, Box<dyn std::error::Error + Send + Sync>> {
        Ok(JobBatchCompletion::CompleteAll)
    }
}

struct Telemetry {
    provider: SdkTracerProvider,
    exporter: InMemorySpanExporter,
    _subscriber: tracing::subscriber::DefaultGuard,
}

impl Telemetry {
    fn install() -> Self {
        Self::install_at_level(LevelFilter::INFO)
    }

    fn install_at_level(level: LevelFilter) -> Self {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(level).with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("job-trace-context-test"))
                .with_level(true),
        );
        let guard = tracing::subscriber::set_default(subscriber);
        tracing::callsite::rebuild_interest_cache();
        Self {
            provider,
            exporter,
            _subscriber: guard,
        }
    }

    fn spans(&self) -> Vec<SpanData> {
        self.provider.force_flush().expect("flush spans");
        self.exporter.get_finished_spans().expect("finished spans")
    }
}

fn producer_span(trace_id: &str, span_id: &str) -> tracing::Span {
    let span = tracing::info_span!(parent: None, "test.producer");
    span.set_parent(
        Context::new().with_remote_span_context(SpanContext::new(
            TraceId::from_hex(trace_id).expect("producer trace id"),
            SpanId::from_hex(span_id).expect("producer parent span id"),
            TraceFlags::SAMPLED,
            true,
            TraceState::from_key_value([("galoy", "retain"), ("vendor", "state")])
                .expect("retention state"),
        )),
    )
    .expect("remote parent applies before activation");
    span
}

async fn spawn_with_producer(
    spawner: &JobSpawner<NoopConfig>,
    id: JobId,
    trace_id: &str,
    parent_span_id: &str,
) -> anyhow::Result<TraceId> {
    let producer = producer_span(trace_id, parent_span_id);
    let trace_id = producer.context().span().span_context().trace_id();
    spawner.spawn(id, NoopConfig).instrument(producer).await?;
    Ok(trace_id)
}

fn only_span<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    let matching: Vec<_> = spans.iter().filter(|span| span.name == name).collect();
    assert_eq!(matching.len(), 1, "expected exactly one {name} span");
    matching[0]
}

fn producer_spawn_span(spans: &[SpanData], trace_id: TraceId) -> &SpanData {
    spans
        .iter()
        .find(|span| {
            span.name == "job_spawner.spawn_spec_in_op" && span.span_context.trace_id() == trace_id
        })
        .expect("job's persisted producer spawn span")
}

fn linked_job_id(link: &opentelemetry::trace::Link) -> String {
    link.attributes
        .iter()
        .find_map(|attribute| {
            (attribute.key.as_str() == "job.id").then(|| match &attribute.value {
                opentelemetry::Value::String(value) => value.as_str().to_string(),
                other => panic!("job.id must be a string, got {other:?}"),
            })
        })
        .expect("link job.id")
}

fn captured_producer(
    trace_id: &str,
    parent_span_id: &str,
) -> (es_entity::context::TracingContext, SpanContext) {
    let producer = producer_span(trace_id, parent_span_id);
    let identity = producer.context().span().span_context().clone();
    let context = producer.in_scope(|| {
        es_entity::context::TracingContext::current().expect("active producer context")
    });
    (context, identity)
}

fn execution_for(spans: &[SpanData], id: JobId) -> &SpanData {
    let id = id.to_string();
    spans
        .iter()
        .find(|span| {
            span.name == "job.execute_job"
                && span.attributes.iter().any(|attribute| {
                    attribute.key.as_str() == "job_id" && attribute.value.as_str() == id
                })
        })
        .expect("execution for spawned job")
}

fn assert_context(span: &SpanData, producer: &SpanContext) {
    assert_eq!(span.span_context.trace_id(), producer.trace_id());
    assert_eq!(span.parent_span_id, producer.span_id());
    assert_eq!(span.span_context.trace_state().get("galoy"), Some("retain"));
    assert_eq!(span.span_context.trace_state().get("vendor"), Some("state"));
}

/// Exercise the real poll and post-commit reservation entry points at INFO,
/// including the hydration that runs before producer contexts are available.
async fn assert_dispatch_grouping(short_circuit: bool, batched: bool) -> anyhow::Result<()> {
    let telemetry = Telemetry::install();
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool).build()?;
    let mut jobs = Jobs::init(config).await?;
    let job_type = helpers::job_type(if batched {
        "batch-dispatch-grouping"
    } else {
        "dispatch-grouping"
    });
    let spawner = if batched {
        jobs.add_batched_initializer(NoopInitializer {
            job_type: job_type.clone(),
            short_circuit,
        })
    } else {
        jobs.add_initializer(PlainJobInitializer {
            job_type: job_type.clone(),
            short_circuit,
        })
    };
    jobs.start_poll().await?;

    let first = JobId::new();
    let second = JobId::new();
    let (first_context, first_producer) =
        captured_producer("00000000000000000000000000000011", "0000000000000011");
    let (second_context, second_producer) =
        captured_producer("00000000000000000000000000000012", "0000000000000012");
    // One transaction makes both rows available together. Opting out of
    // short-circuiting forces the poll path; opting in claims before commit,
    // so the poll cannot steal these rows from the hook's spawned futures.
    spawner
        .spawn_all(vec![
            JobSpec::new(first, NoopConfig).tracing_context(first_context),
            JobSpec::new(second, NoopConfig).tracing_context(second_context),
        ])
        .await?;
    let outcomes = jobs
        .handles(vec![first, second])
        .await_all(Duration::from_secs(30))
        .await?;
    assert!(
        outcomes
            .iter()
            .all(|o| o.state() == JobTerminalState::Completed)
    );
    jobs.shutdown().await?;
    let spans = telemetry.spans();

    let work_name = if short_circuit {
        "job.dispatch_reserved"
    } else {
        "job.load_and_dispatch_claimed"
    };
    let other_path = if short_circuit {
        "job.load_and_dispatch_claimed"
    } else {
        "job.dispatch_reserved"
    };
    assert!(!spans.iter().any(|s| s.name == other_path));
    assert!(!spans.iter().any(|s| s.name == "job.poll_and_dispatch"));
    let work: Vec<_> = spans.iter().filter(|s| s.name == work_name).collect();
    assert!(!work.is_empty(), "claimed work must have an INFO ancestor");
    let repo_name = if short_circuit && !batched {
        "job_repo.find_by_id"
    } else {
        "job_repo.find_all"
    };
    for ancestor in &work {
        assert_eq!(ancestor.parent_span_id, SpanId::INVALID);
        assert_ne!(ancestor.span_context.trace_id(), first_producer.trace_id());
        assert_ne!(ancestor.span_context.trace_id(), second_producer.trace_id());
        assert!(
            spans.iter().any(|s| {
                s.name == repo_name
                    && s.parent_span_id == ancestor.span_context.span_id()
                    && s.span_context.trace_id() == ancestor.span_context.trace_id()
            }),
            "{repo_name} must be inside {work_name}; captured names/parents: {:?}",
            spans
                .iter()
                .map(|s| (&s.name, s.parent_span_id, s.span_context.span_id()))
                .collect::<Vec<_>>()
        );
        let n_items = ancestor
            .attributes
            .iter()
            .find(|a| a.key.as_str() == "n_items")
            .expect("work span item count");
        assert_eq!(
            n_items.value.as_str().parse::<usize>()?,
            ancestor.links.links.len()
        );
        assert!(
            ancestor
                .attributes
                .iter()
                .any(|a| a.key.as_str() == "poller_id")
        );
        if short_circuit {
            assert!(
                ancestor
                    .attributes
                    .iter()
                    .any(|a| a.key.as_str() == "job_type" && a.value.as_str() == job_type.as_str())
            );
        }
        assert_eq!(ancestor.links.dropped_count, 0);
    }
    let work_links: Vec<_> = work.iter().flat_map(|s| &s.links.links).collect();
    assert_eq!(work_links.len(), 2);
    for (id, producer) in [(first, &first_producer), (second, &second_producer)] {
        let link = work_links
            .iter()
            .find(|l| linked_job_id(l) == id.to_string())
            .expect("hydrated job must link its producer to the work ancestor");
        assert_eq!(link.span_context.trace_id(), producer.trace_id());
        assert_eq!(link.span_context.span_id(), producer.span_id());
        assert_eq!(link.span_context.trace_state(), producer.trace_state());
        if !batched {
            assert_context(execution_for(&spans, id), producer);
        }
    }

    if !short_circuit {
        let dispatch_name = if batched {
            "job.dispatch_batches"
        } else {
            "job.dispatch_job"
        };
        let dispatches: Vec<_> = spans.iter().filter(|s| s.name == dispatch_name).collect();
        assert_eq!(dispatches.len(), if batched { 1 } else { 2 });
        for dispatch in dispatches {
            assert!(work.iter().any(|w| {
                dispatch.parent_span_id == w.span_context.span_id()
                    && dispatch.span_context.trace_id() == w.span_context.trace_id()
            }));
        }
        if batched {
            let batch_dispatch = only_span(&spans, "job.dispatch_batch");
            let batches = only_span(&spans, "job.dispatch_batches");
            assert_eq!(
                batch_dispatch.parent_span_id,
                batches.span_context.span_id()
            );
        }
    }
    if batched {
        let batch = only_span(&spans, "job.execute_batch");
        assert_eq!(batch.parent_span_id, SpanId::INVALID);
        assert!(
            work.iter()
                .all(|w| w.span_context.trace_id() != batch.span_context.trace_id())
        );
        assert_eq!(batch.links.dropped_count, 0);
        assert_eq!(batch.links.links.len(), 2);
        for (id, producer) in [(first, first_producer), (second, second_producer)] {
            let link = batch
                .links
                .links
                .iter()
                .find(|l| linked_job_id(l) == id.to_string())
                .expect("batch keeps every producer link");
            assert_eq!(link.span_context.trace_id(), producer.trace_id());
            assert_eq!(link.span_context.span_id(), producer.span_id());
            assert_eq!(link.span_context.trace_state(), producer.trace_state());
        }
    }
    Ok(())
}

#[tokio::test]
async fn poll_job_hydration_and_dispatch_are_grouped() -> anyhow::Result<()> {
    assert_dispatch_grouping(false, false).await
}

#[tokio::test]
async fn reserved_job_hydration_and_dispatch_are_grouped() -> anyhow::Result<()> {
    assert_dispatch_grouping(true, false).await
}

#[tokio::test]
async fn poll_batch_hydration_and_dispatch_are_grouped() -> anyhow::Result<()> {
    assert_dispatch_grouping(false, true).await
}

#[tokio::test]
async fn reserved_batch_hydration_and_dispatch_are_grouped() -> anyhow::Result<()> {
    assert_dispatch_grouping(true, true).await
}

#[tokio::test]
async fn idle_polls_open_no_work_spans_and_stay_debug() -> anyhow::Result<()> {
    // Capture DEBUG too, so the absence assertion cannot pass without any
    // actual polls, and an accidental promotion to INFO fails explicitly.
    let telemetry = Telemetry::install_at_level(LevelFilter::DEBUG);
    let pool = helpers::init_pool().await?;
    let (clock, controller) = es_entity::clock::ClockHandle::manual();
    let config = JobSvcConfig::builder().pool(pool).clock(clock).build()?;
    let mut jobs = Jobs::init(config).await?;
    jobs.add_initializer(PlainJobInitializer {
        job_type: helpers::job_type("idle-dispatch-grouping"),
        short_circuit: true,
    });
    jobs.start_poll().await?;
    for expected_polls in 1..=3 {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if telemetry
                    .spans()
                    .iter()
                    .filter(|s| s.name == "job.poll_and_dispatch")
                    .count()
                    >= expected_polls
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await?;
        controller.advance(Duration::from_secs(60)).await;
    }
    jobs.shutdown().await?;
    let spans = telemetry.spans();
    assert!(!spans.iter().any(|s| matches!(
        s.name.as_ref(),
        "job.load_and_dispatch_claimed"
            | "job.dispatch_reserved"
            | "job.dispatch_job"
            | "job.dispatch_batches"
            | "job.dispatch_batch"
            | "job_repo.find_all"
            | "job_repo.find_by_id"
    )));
    for poll in spans.iter().filter(|s| s.name == "job.poll_and_dispatch") {
        assert!(
            poll.attributes
                .iter()
                .any(|a| a.key.as_str() == "level" && a.value.as_str() == "DEBUG")
        );
        assert!(
            poll.attributes
                .iter()
                .any(|a| a.key.as_str() == "n_jobs_to_start" && a.value.as_str() == "0")
        );
    }
    Ok(())
}

#[tokio::test]
async fn bulk_specs_preserve_individual_producers_and_current_context_fallback()
-> anyhow::Result<()> {
    let telemetry = Telemetry::install();
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let spawner = jobs.add_initializer(PlainJobInitializer {
        job_type: helpers::job_type("bulk-explicit-trace-context"),
        short_circuit: true,
    });
    let (first_context, first_producer) =
        captured_producer("00000000000000000000000000000005", "0000000000000005");
    let (second_context, second_producer) =
        captured_producer("00000000000000000000000000000006", "0000000000000006");
    let resident = producer_span("00000000000000000000000000000007", "0000000000000007");
    let resident_trace = resident.context().span().span_context().trace_id();
    let first = JobId::new();
    let second = JobId::new();
    let fallback = JobId::new();
    let dedup_key = helpers::unique("producer-context");
    let handles = spawner
        .spawn_all(vec![
            JobSpec::new(first, NoopConfig)
                .tracing_context(first_context)
                .dedup_key(dedup_key.clone()),
            JobSpec::new(second, NoopConfig).tracing_context(second_context.clone()),
            JobSpec::new(fallback, NoopConfig),
            JobSpec::new(JobId::new(), NoopConfig)
                .tracing_context(second_context.clone())
                .dedup_key(dedup_key.clone()),
        ])
        .instrument(resident)
        .await?;
    assert_eq!(handles.len(), 4);
    assert!(handles[0].created());
    assert!(!handles[3].created());
    assert_eq!(handles[3].id(), first);
    let existing = spawner
        .spawn_spec(
            JobSpec::new(JobId::new(), NoopConfig)
                .tracing_context(second_context)
                .dedup_key(dedup_key),
        )
        .await?;
    assert!(!existing.created());
    assert_eq!(existing.id(), first);
    jobs.start_poll().await?;
    let outcomes = jobs
        .handles(vec![first, second, fallback])
        .await_all(Duration::from_secs(30))
        .await?;
    assert!(
        outcomes
            .iter()
            .all(|outcome| outcome.state() == JobTerminalState::Completed)
    );
    jobs.shutdown().await?;
    let spans = telemetry.spans();
    assert_context(execution_for(&spans, first), &first_producer);
    assert_context(execution_for(&spans, second), &second_producer);
    let bulk_spawn = only_span(&spans, "job_spawner.spawn_all_in_op");
    let fallback = execution_for(&spans, fallback);
    assert_eq!(fallback.span_context.trace_id(), resident_trace);
    assert_eq!(fallback.parent_span_id, bulk_spawn.span_context.span_id());
    Ok(())
}

#[tokio::test]
async fn single_spec_preserves_explicit_producer() -> anyhow::Result<()> {
    let telemetry = Telemetry::install();
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let spawner = jobs.add_initializer(PlainJobInitializer {
        job_type: helpers::job_type("single-explicit-trace-context"),
        short_circuit: true,
    });
    let (context, producer) =
        captured_producer("00000000000000000000000000000008", "0000000000000008");
    let id = JobId::new();
    spawner
        .spawn_spec(JobSpec::new(id, NoopConfig).tracing_context(context))
        .await?;
    jobs.start_poll().await?;
    let outcome = jobs
        .handle(id)
        .await_completion(Duration::from_secs(30))
        .await?;
    assert_eq!(outcome.state(), JobTerminalState::Completed);
    jobs.shutdown().await?;
    assert_context(execution_for(&telemetry.spans(), id), &producer);
    Ok(())
}

#[tokio::test]
async fn ordinary_job_adopts_persisted_parent_and_tracestate() -> anyhow::Result<()> {
    let telemetry = Telemetry::install();
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let spawner = jobs.add_initializer(PlainJobInitializer {
        job_type: helpers::job_type("ordinary-trace-context"),
        short_circuit: true,
    });

    let id = JobId::new();
    let producer_trace_id = spawn_with_producer(
        &spawner,
        id,
        "00000000000000000000000000000004",
        "0000000000000004",
    )
    .await?;

    jobs.start_poll().await?;
    let outcome = jobs
        .handle(id)
        .await_completion(Duration::from_secs(30))
        .await?;
    assert_eq!(outcome.state(), JobTerminalState::Completed);
    jobs.shutdown().await?;

    let spans = telemetry.spans();
    let execution = only_span(&spans, "job.execute_job");
    let producer = producer_spawn_span(&spans, producer_trace_id);
    assert_eq!(execution.span_context.trace_id(), producer_trace_id);
    assert_eq!(execution.parent_span_id, producer.span_context.span_id());
    assert_eq!(
        execution.span_context.trace_state().get("galoy"),
        Some("retain")
    );
    assert!(execution.links.links.is_empty());
    Ok(())
}

#[tokio::test]
async fn singleton_batch_adopts_persisted_parent_and_tracestate() -> anyhow::Result<()> {
    let telemetry = Telemetry::install();
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let spawner = jobs.add_batched_initializer(NoopInitializer {
        job_type: helpers::job_type("singleton-trace-context"),
        short_circuit: true,
    });

    let id = JobId::new();
    let producer_trace_id = spawn_with_producer(
        &spawner,
        id,
        "00000000000000000000000000000001",
        "0000000000000001",
    )
    .await?;

    jobs.start_poll().await?;
    let outcome = jobs
        .handle(id)
        .await_completion(Duration::from_secs(30))
        .await?;
    assert_eq!(outcome.state(), JobTerminalState::Completed);
    jobs.shutdown().await?;

    let spans = telemetry.spans();
    let batch = only_span(&spans, "job.execute_batch");
    let producer = producer_spawn_span(&spans, producer_trace_id);
    assert_eq!(batch.span_context.trace_id(), producer_trace_id);
    assert_eq!(batch.parent_span_id, producer.span_context.span_id());
    assert_eq!(
        batch.span_context.trace_state().get("galoy"),
        Some("retain")
    );
    assert!(batch.links.links.is_empty());
    Ok(())
}

#[tokio::test]
async fn multi_item_batch_links_every_persisted_producer() -> anyhow::Result<()> {
    let telemetry = Telemetry::install();
    let pool = helpers::init_pool().await?;
    let config = JobSvcConfig::builder().pool(pool).build().unwrap();
    let mut jobs = Jobs::init(config).await?;
    let spawner = jobs.add_batched_initializer(NoopInitializer {
        job_type: helpers::job_type("multi-trace-context"),
        short_circuit: true,
    });

    let first = JobId::new();
    let second = JobId::new();
    let first_trace = spawn_with_producer(
        &spawner,
        first,
        "00000000000000000000000000000002",
        "0000000000000002",
    )
    .await?;
    let second_trace = spawn_with_producer(
        &spawner,
        second,
        "00000000000000000000000000000003",
        "0000000000000003",
    )
    .await?;

    jobs.start_poll().await?;
    let outcomes = jobs
        .handles(vec![first, second])
        .await_all(Duration::from_secs(30))
        .await?;
    assert!(
        outcomes
            .iter()
            .all(|outcome| outcome.state() == JobTerminalState::Completed)
    );
    jobs.shutdown().await?;

    let spans = telemetry.spans();
    let batch = only_span(&spans, "job.execute_batch");
    assert_eq!(batch.parent_span_id, SpanId::INVALID);
    assert_eq!(batch.links.dropped_count, 0);
    assert_eq!(batch.links.links.len(), 2);

    let expected_job_ids: BTreeSet<String> = [first, second].iter().map(JobId::to_string).collect();
    let actual_job_ids: BTreeSet<String> = batch.links.links.iter().map(linked_job_id).collect();
    assert_eq!(actual_job_ids, expected_job_ids);

    let expected_traces: BTreeSet<String> = [first_trace, second_trace]
        .iter()
        .map(TraceId::to_string)
        .collect();
    let actual_traces: BTreeSet<String> = batch
        .links
        .links
        .iter()
        .map(|link| link.span_context.trace_id().to_string())
        .collect();
    assert_eq!(actual_traces, expected_traces);

    for link in &batch.links.links {
        let trace_id = link.span_context.trace_id();
        let producer = producer_spawn_span(&spans, trace_id);
        assert_eq!(link.span_context.span_id(), producer.span_context.span_id());
        assert_eq!(link.span_context.trace_state().get("galoy"), Some("retain"));
    }
    Ok(())
}
