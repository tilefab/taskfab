//! The handler contract: what a task is, what it receives and what it returns.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use serde::Serialize;
use serde::de::DeserializeOwned;
use taskfab_api::{
    ApiResult, ExecutionPolicy, Output, RunId, SubmitOptions, TaskName, limits, text,
};
use tokio_util::sync::CancellationToken;

use crate::process::ProcessSpec;

/// The error of one attempt of a handler.
///
/// `TaskError` converts from every `std::error::Error`, so that `?` works in a handler: the
/// conversion gives `Retryable`, with the error's message followed by those of its sources.
/// For that conversion to be possible, `TaskError` itself does not implement
/// `std::error::Error`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskError {
    /// May succeed if tried again: retried according to the policy.
    Retryable(String),
    /// Will not succeed if tried again: the run fails at once.
    Permanent(String),
    /// The handler stopped because `ctx.cancelled()` fired.
    Cancelled,
}

impl TaskError {
    /// A retryable error.
    pub fn retryable(message: impl Into<String>) -> Self {
        Self::Retryable(message.into())
    }

    /// A permanent error.
    pub fn permanent(message: impl Into<String>) -> Self {
        Self::Permanent(message.into())
    }
}

impl std::fmt::Display for TaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Retryable(m) | Self::Permanent(m) => f.write_str(m),
            Self::Cancelled => f.write_str("cancelled"),
        }
    }
}

impl<E: std::error::Error + Send + Sync + 'static> From<E> for TaskError {
    fn from(error: E) -> Self {
        let mut message = error.to_string();
        let mut source = error.source();
        while let Some(s) = source {
            message.push_str(": ");
            message.push_str(&s.to_string());
            if message.len() > limits::ATTEMPT_ERROR_BYTES {
                break;
            }
            source = s.source();
        }
        text::truncate_string(&mut message, limits::ATTEMPT_ERROR_BYTES);
        Self::Retryable(message)
    }
}

/// The engine's side of a run context: progress and child submissions.
#[async_trait]
pub(crate) trait ContextHost: Send + Sync + 'static {
    fn progress(&self, run: RunId, fraction: Option<f32>, message: Option<String>);
    async fn submit_child(
        &self,
        parent: RunId,
        task: &TaskName,
        params: serde_json::Value,
        options: SubmitOptions,
    ) -> ApiResult<RunId>;
}

/// What a handler receives for one attempt.
#[derive(Clone)]
pub struct RunContext {
    pub(crate) run_id: RunId,
    pub(crate) attempt: u32,
    pub(crate) attempts_left: u32,
    pub(crate) task: TaskName,
    pub(crate) token: CancellationToken,
    pub(crate) span: tracing::Span,
    pub(crate) host: Arc<dyn ContextHost>,
}

impl std::fmt::Debug for RunContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunContext")
            .field("run_id", &self.run_id)
            .field("attempt", &self.attempt)
            .field("task", &self.task)
            .finish_non_exhaustive()
    }
}

impl RunContext {
    /// The id of the run.
    pub fn run_id(&self) -> RunId {
        self.run_id
    }

    /// The attempt number, from 1, never reused.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// The task of the run.
    pub fn task(&self) -> &TaskName {
        &self.task
    }

    /// How many more attempts the retry policy allows after this one.
    pub fn attempts_left(&self) -> u32 {
        self.attempts_left
    }

    /// Completes when the attempt must stop: a cancellation, its timeout or a shutdown.
    pub async fn cancelled(&self) {
        self.token.cancelled().await;
    }

    /// Whether the attempt must stop.
    pub fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    /// Reports progress: a fraction in `[0, 1]` (clamped; NaN is no fraction) and a
    /// message (cut to 256 bytes). Coalesced: at most one event every 250 ms, the last
    /// value always published. Never fails.
    pub fn progress(&self, fraction: Option<f32>, message: Option<String>) {
        self.host.progress(self.run_id, fraction, message);
    }

    /// Submits another run, with the actor `run:<id of this run>`.
    pub async fn submit(
        &self,
        task: &TaskName,
        params: serde_json::Value,
        options: SubmitOptions,
    ) -> ApiResult<RunId> {
        self.host
            .submit_child(self.run_id, task, params, options)
            .await
    }

    /// The `tracing` span of the attempt: events inside it become the run's logs.
    pub fn span(&self) -> &tracing::Span {
        &self.span
    }
}

/// The code of an in-process task.
#[async_trait]
pub trait TaskHandler: Send + Sync + 'static {
    /// Runs one attempt. `params` were validated against the task's schema.
    async fn run(&self, ctx: RunContext, params: serde_json::Value) -> Result<Output, TaskError>;
}

/// A handler made of an async function with typed parameters and result.
struct Typed<P, R, F> {
    f: F,
    _types: PhantomData<fn(P) -> R>,
}

#[async_trait]
impl<P, R, F, Fut> TaskHandler for Typed<P, R, F>
where
    P: DeserializeOwned + Send + 'static,
    R: Serialize + Send + 'static,
    F: Fn(RunContext, P) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<R, TaskError>> + Send + 'static,
{
    async fn run(&self, ctx: RunContext, params: serde_json::Value) -> Result<Output, TaskError> {
        let params: P = serde_json::from_value(params)
            .map_err(|e| TaskError::Permanent(format!("cannot read the parameters: {e}")))?;
        let result = (self.f)(ctx, params).await?;
        let data = serde_json::to_value(result).map_err(|e| {
            TaskError::Permanent(format!("{}{e}", crate::executor::INVALID_OUTPUT_PREFIX))
        })?;
        Ok(Output::data(data))
    }
}

/// How a task runs.
#[derive(Clone)]
pub(crate) enum TaskKind {
    Handler(Arc<dyn TaskHandler>),
    Process(Arc<ProcessSpec>),
}

/// The definition of a task, registered with `EngineBuilder::task`.
#[derive(Clone)]
pub struct TaskSpec {
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) schema: Option<serde_json::Value>,
    pub(crate) policy: ExecutionPolicy,
    pub(crate) tags: Vec<String>,
    pub(crate) kind: TaskKind,
}

impl std::fmt::Debug for TaskSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskSpec")
            .field("name", &self.name)
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl TaskSpec {
    /// A task run by an in-process handler.
    pub fn new(name: impl Into<String>, handler: impl TaskHandler) -> Self {
        Self::with_kind(name, TaskKind::Handler(Arc::new(handler)))
    }

    /// A task run by an in-process handler shared with other tasks.
    pub fn shared(name: impl Into<String>, handler: Arc<dyn TaskHandler>) -> Self {
        Self::with_kind(name, TaskKind::Handler(handler))
    }

    /// A task that runs an external program.
    pub fn process(name: impl Into<String>, process: ProcessSpec) -> Self {
        Self::with_kind(name, TaskKind::Process(Arc::new(process)))
    }

    /// A task made of an async function: the schema comes from `P`, the result `R` becomes
    /// the output's data.
    pub fn typed<P, R, F, Fut>(name: impl Into<String>, f: F) -> Self
    where
        P: DeserializeOwned + schemars::JsonSchema + Send + 'static,
        R: Serialize + Send + 'static,
        F: Fn(RunContext, P) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, TaskError>> + Send + 'static,
    {
        Self::new(
            name,
            Typed {
                f,
                _types: PhantomData,
            },
        )
        .params_schema::<P>()
    }

    fn with_kind(name: impl Into<String>, kind: TaskKind) -> Self {
        Self {
            name: name.into(),
            description: String::new(),
            schema: None,
            policy: ExecutionPolicy::default(),
            tags: Vec::new(),
            kind,
        }
    }

    /// Sets the description.
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    /// Sets the parameter schema from a type.
    pub fn params_schema<T: schemars::JsonSchema>(mut self) -> Self {
        self.schema = Some(schemars::schema_for!(T).to_value());
        self
    }

    /// Sets the parameter schema as JSON.
    pub fn params_schema_json(mut self, schema: serde_json::Value) -> Self {
        self.schema = Some(schema);
        self
    }

    /// Sets the execution policy.
    pub fn policy(mut self, policy: ExecutionPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Adds a tag.
    pub fn tag(mut self, tag: impl Into<String>) -> Self {
        self.tags.push(tag.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Outer(std::io::Error);

    impl std::fmt::Display for Outer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("cannot open the report")
        }
    }

    impl std::error::Error for Outer {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }

    #[test]
    fn question_mark_gives_a_retryable_error_with_its_sources() {
        fn fails() -> Result<(), TaskError> {
            Err(Outer(std::io::Error::other("disk full")))?;
            Ok(())
        }
        assert_eq!(
            fails(),
            Err(TaskError::Retryable(
                "cannot open the report: disk full".into()
            ))
        );
    }
}
