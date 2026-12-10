//! Tasks that run an external program, never through a shell.

use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use taskfab_api::{LogLevel, Output, Violation, limits};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio_util::sync::CancellationToken;

use crate::executor::HandlerResult;
use crate::logs::AttemptLog;
use crate::task::TaskError;

/// The environment variables a process inherits by default.
#[cfg(unix)]
const DEFAULT_INHERITED: &[&str] = &["PATH", "HOME", "USER", "LANG", "LC_*", "TZ", "TMPDIR"];
#[cfg(windows)]
const DEFAULT_INHERITED: &[&str] = &[
    "PATH",
    "PATHEXT",
    "SYSTEMROOT",
    "WINDIR",
    "TEMP",
    "TMP",
    "USERPROFILE",
];

/// The variables the engine sets for every process.
const OUTPUT_VAR: &str = "TASKFAB_OUTPUT";
const RUN_ID_VAR: &str = "TASKFAB_RUN_ID";
const ATTEMPT_VAR: &str = "TASKFAB_ATTEMPT";

/// Which variables of the engine's environment a process inherits.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum InheritEnv {
    /// Every variable.
    All,
    /// The listed names; a name ending with `*` is a prefix.
    List(Vec<String>),
    /// None.
    None,
}

/// The outcome of an exit code that no list names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitOutcome {
    /// Retried according to the policy.
    Retryable,
    /// The run fails at once.
    Permanent,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Piece {
    Text(String),
    Param(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Arg {
    Fixed(String),
    Param {
        name: String,
        allow_leading_dash: bool,
        after_end_of_options: bool,
    },
    Template {
        source: String,
        pieces: Vec<Piece>,
    },
}

/// The definition of a process task.
#[derive(Debug, Clone)]
pub struct ProcessSpec {
    program: PathBuf,
    args: Vec<Arg>,
    end_of_options: bool,
    env: Vec<(String, String)>,
    env_params: Vec<(String, String)>,
    inherit: InheritEnv,
    working_dir: Option<PathBuf>,
    permanent: Vec<RangeInclusive<i32>>,
    retryable: Vec<RangeInclusive<i32>>,
    default_outcome: ExitOutcome,
    template_errors: Vec<String>,
}

fn parse_template(template: &str) -> Result<Vec<Piece>, String> {
    let mut pieces = Vec::new();
    let mut text = String::new();
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '{' if chars.peek() == Some(&'{') => {
                chars.next();
                text.push('{');
            }
            '}' if chars.peek() == Some(&'}') => {
                chars.next();
                text.push('}');
            }
            '{' => {
                let mut name = String::new();
                loop {
                    match chars.next() {
                        Some('}') => break,
                        Some(c) => name.push(c),
                        None => return Err(format!("unclosed placeholder in {template:?}")),
                    }
                }
                if name.is_empty() {
                    return Err(format!("empty placeholder in {template:?}"));
                }
                if !text.is_empty() {
                    pieces.push(Piece::Text(std::mem::take(&mut text)));
                }
                pieces.push(Piece::Param(name));
            }
            '}' => return Err(format!("lone `}}` in {template:?}: write `}}}}`")),
            c => text.push(c),
        }
    }
    if !text.is_empty() {
        pieces.push(Piece::Text(text));
    }
    Ok(pieces)
}

/// The text a parameter becomes: a string as is, `null` empty, anything else its JSON.
fn param_text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

impl ProcessSpec {
    /// A process running `program`, with no argument.
    pub fn new(program: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            end_of_options: false,
            env: Vec::new(),
            env_params: Vec::new(),
            inherit: InheritEnv::List(DEFAULT_INHERITED.iter().map(|s| (*s).to_owned()).collect()),
            working_dir: None,
            permanent: Vec::new(),
            retryable: Vec::new(),
            default_outcome: ExitOutcome::Retryable,
            template_errors: Vec::new(),
        }
    }

    /// A fixed argument.
    pub fn arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(Arg::Fixed(arg.into()));
        self
    }

    /// An argument that is the whole value of a parameter. A value starting with `-` is
    /// refused, unless the argument comes after `end_of_options()`.
    pub fn arg_param(mut self, param: impl Into<String>) -> Self {
        self.args.push(Arg::Param {
            name: param.into(),
            allow_leading_dash: false,
            after_end_of_options: self.end_of_options,
        });
        self
    }

    /// Like `arg_param`, accepting a value that starts with `-`.
    pub fn arg_param_allow_leading_dash(mut self, param: impl Into<String>) -> Self {
        self.args.push(Arg::Param {
            name: param.into(),
            allow_leading_dash: true,
            after_end_of_options: self.end_of_options,
        });
        self
    }

    /// An argument made of fixed text and `{name}` placeholders (`{{`, `}}` for braces).
    pub fn arg_template(mut self, template: impl Into<String>) -> Self {
        let source = template.into();
        match parse_template(&source) {
            Ok(pieces) => self.args.push(Arg::Template { source, pieces }),
            Err(e) => self.template_errors.push(e),
        }
        self
    }

    /// A literal `--`: later `arg_param` arguments accept a leading `-`.
    pub fn end_of_options(mut self) -> Self {
        self.args.push(Arg::Fixed("--".to_owned()));
        self.end_of_options = true;
        self
    }

    /// Adds an environment variable.
    pub fn env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.push((name.into(), value.into()));
        self
    }

    /// Passes a parameter as an environment variable: the way for secrets.
    pub fn env_param(mut self, name: impl Into<String>, param: impl Into<String>) -> Self {
        self.env_params.push((name.into(), param.into()));
        self
    }

    /// Sets which variables of the engine's environment the process inherits.
    pub fn inherit_env(mut self, inherit: InheritEnv) -> Self {
        self.inherit = inherit;
        self
    }

    /// Sets the working directory.
    pub fn working_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.working_dir = Some(dir.into());
        self
    }

    /// Exit codes that fail the run at once.
    pub fn permanent_exit_codes(
        mut self,
        codes: impl IntoIterator<Item = RangeInclusive<i32>>,
    ) -> Self {
        self.permanent.extend(codes);
        self
    }

    /// Exit codes that are retried.
    pub fn retryable_exit_codes(
        mut self,
        codes: impl IntoIterator<Item = RangeInclusive<i32>>,
    ) -> Self {
        self.retryable.extend(codes);
        self
    }

    /// The outcome of an exit code no list names (default: `Retryable`).
    pub fn default_exit_outcome(mut self, outcome: ExitOutcome) -> Self {
        self.default_outcome = outcome;
        self
    }

    fn params_used(&self) -> impl Iterator<Item = &str> {
        let args = self.args.iter().flat_map(|a| match a {
            Arg::Param { name, .. } => vec![name.as_str()],
            Arg::Template { pieces, .. } => pieces
                .iter()
                .filter_map(|p| match p {
                    Piece::Param(n) => Some(n.as_str()),
                    Piece::Text(_) => None,
                })
                .collect(),
            Arg::Fixed(_) => Vec::new(),
        });
        args.chain(self.env_params.iter().map(|(_, p)| p.as_str()))
    }

    /// Checks the definition against the task's schema, at build time.
    pub(crate) fn validate(&self, schema: Option<&Value>) -> Result<(), String> {
        if let Some(e) = self.template_errors.first() {
            return Err(e.clone());
        }
        for arg in &self.args {
            if let Arg::Template { source, pieces } = arg
                && pieces.len() == 1
                && matches!(pieces[0], Piece::Param(_))
            {
                return Err(format!(
                    "the template {source:?} is a single placeholder: use arg_param"
                ));
            }
        }
        let properties = schema
            .and_then(|s| s.get("properties"))
            .and_then(Value::as_object);
        for name in self.params_used() {
            if !properties.is_some_and(|p| p.contains_key(name)) {
                return Err(format!(
                    "the parameter {name:?} is not a property of the task's schema"
                ));
            }
        }
        for (name, _) in self.env.iter().chain(&self.env_params) {
            if name.starts_with("TASKFAB_") {
                return Err(format!("the variable {name} is reserved by the engine"));
            }
        }
        for range in self.permanent.iter().chain(&self.retryable) {
            if range.contains(&0) {
                return Err("an exit code list holds 0, which is success".to_owned());
            }
        }
        for p in &self.permanent {
            for r in &self.retryable {
                if p.start() <= r.end() && r.start() <= p.end() {
                    return Err(format!(
                        "exit codes {}..={} are both permanent and retryable",
                        p.start().max(r.start()),
                        p.end().min(r.end())
                    ));
                }
            }
        }
        Ok(())
    }

    /// The value of a parameter, or its schema default; `None` when absent.
    fn lookup<'a>(params: &'a Value, schema: Option<&'a Value>, name: &str) -> Option<&'a Value> {
        params.get(name).or_else(|| {
            schema
                .and_then(|s| s.get("properties"))
                .and_then(|p| p.get(name))
                .and_then(|p| p.get("default"))
        })
    }

    /// Checks parameters at submission: a positional value may not start with `-`.
    pub(crate) fn check_params(&self, params: &Value, schema: Option<&Value>) -> Vec<Violation> {
        let mut out = Vec::new();
        for arg in &self.args {
            if let Arg::Param {
                name,
                allow_leading_dash: false,
                after_end_of_options: false,
            } = arg
                && let Some(v) = Self::lookup(params, schema, name)
                && param_text(v).starts_with('-')
            {
                out.push(Violation::new(
                    format!("/{name}"),
                    "a positional argument may not start with `-`",
                ));
            }
        }
        out
    }

    fn build_args(&self, params: &Value, schema: Option<&Value>) -> Vec<String> {
        let mut out = Vec::new();
        'args: for arg in &self.args {
            match arg {
                Arg::Fixed(s) => out.push(s.clone()),
                Arg::Param { name, .. } => {
                    if let Some(v) = Self::lookup(params, schema, name) {
                        out.push(param_text(v));
                    }
                }
                Arg::Template { pieces, .. } => {
                    let mut s = String::new();
                    for piece in pieces {
                        match piece {
                            Piece::Text(t) => s.push_str(t),
                            Piece::Param(name) => match Self::lookup(params, schema, name) {
                                Some(v) => s.push_str(&param_text(v)),
                                None => continue 'args,
                            },
                        }
                    }
                    out.push(s);
                }
            }
        }
        out
    }

    fn exit_outcome(&self, code: i32) -> ExitOutcome {
        if self.permanent.iter().any(|r| r.contains(&code)) {
            ExitOutcome::Permanent
        } else if self.retryable.iter().any(|r| r.contains(&code)) {
            ExitOutcome::Retryable
        } else {
            self.default_outcome
        }
    }

    fn inherits(&self, name: &str) -> bool {
        match &self.inherit {
            InheritEnv::All => true,
            InheritEnv::None => false,
            InheritEnv::List(names) => names.iter().any(|n| match n.strip_suffix('*') {
                Some(prefix) => name.starts_with(prefix),
                None => n == name,
            }),
        }
    }

    /// The program's file name, the only part of the command the engine logs.
    pub(crate) fn program_name(&self) -> String {
        self.program.file_name().map_or_else(
            || self.program.display().to_string(),
            |n| n.to_string_lossy().into_owned(),
        )
    }
}

/// What a process attempt needs from the engine.
pub(crate) struct ProcessRun<'a> {
    pub(crate) spec: &'a ProcessSpec,
    pub(crate) schema: Option<&'a Value>,
    pub(crate) params: &'a Value,
    pub(crate) run_id: String,
    pub(crate) attempt: u32,
    pub(crate) log: Arc<AttemptLog>,
    pub(crate) token: CancellationToken,
    pub(crate) max_output_bytes: usize,
}

/// Reads lines of at most 16 KiB (longer ones are cut) into the attempt's logs.
async fn pump(
    reader: impl AsyncRead + Unpin,
    level: LogLevel,
    log: Arc<AttemptLog>,
    target: String,
) {
    let mut reader = BufReader::new(reader);
    let mut line = Vec::new();
    loop {
        line.clear();
        let mut cut = false;
        loop {
            let buf = match reader.fill_buf().await {
                Ok(buf) => buf,
                Err(_) => return,
            };
            if buf.is_empty() {
                if line.is_empty() && !cut {
                    return;
                }
                break;
            }
            let (chunk, done) = match buf.iter().position(|b| *b == b'\n') {
                Some(i) => (&buf[..=i], true),
                None => (buf, false),
            };
            let room = limits::LOG_LINE_BYTES + 4 - line.len().min(limits::LOG_LINE_BYTES + 4);
            if chunk.len() > room {
                line.extend_from_slice(&chunk[..room]);
                cut = true;
            } else {
                line.extend_from_slice(chunk);
            }
            let n = chunk.len();
            reader.consume(n);
            if done {
                break;
            }
        }
        while matches!(line.last(), Some(b'\n' | b'\r')) {
            line.pop();
        }
        let text = String::from_utf8_lossy(&line);
        log.push(level, &target, &text, Vec::new(), log.now());
    }
}

/// A private directory for the output file of one attempt.
struct OutputDir(PathBuf);

impl OutputDir {
    fn create(run_id: &str, attempt: u32) -> std::io::Result<Self> {
        let base = std::env::temp_dir();
        for _ in 0..16 {
            let dir = base.join(format!(
                "taskfab-{}-{attempt}-{:016x}",
                &run_id[run_id.len().saturating_sub(8)..],
                fastrand::u64(..)
            ));
            // Private to its owner on Unix; on Windows, the temporary directory is the
            // user's own.
            #[cfg(unix)]
            let builder = {
                let mut b = std::fs::DirBuilder::new();
                std::os::unix::fs::DirBuilderExt::mode(&mut b, 0o700);
                b
            };
            #[cfg(not(unix))]
            let builder = std::fs::DirBuilder::new();
            match builder.create(&dir) {
                Ok(()) => return Ok(Self(dir)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
        Err(std::io::Error::other(
            "cannot create a private output directory",
        ))
    }

    fn file(&self) -> PathBuf {
        self.0.join("output.json")
    }
}

impl Drop for OutputDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The process group (Unix) or job object (Windows) of a process: a cancel signals it, and
/// it is killed, the process and its children, when the guard drops (once the process
/// exited, or when the attempt's task is aborted after its grace).
struct GroupGuard {
    pid: Option<u32>,
    #[cfg(windows)]
    job: Option<job::Job>,
}

impl GroupGuard {
    fn new(child: &tokio::process::Child) -> Self {
        Self {
            pid: child.id(),
            #[cfg(windows)]
            job: child.raw_handle().and_then(job::Job::assign),
        }
    }

    /// Asks the processes to stop: `SIGTERM` to the group (Unix), `CTRL_BREAK` to the
    /// process group of a console process (Windows).
    fn terminate(&self) {
        #[cfg(unix)]
        self.signal(rustix::process::Signal::TERM);
        #[cfg(windows)]
        if let Some(pid) = self.pid {
            job::ctrl_break(pid);
        }
    }

    #[cfg(unix)]
    fn signal(&self, signal: rustix::process::Signal) {
        if let Some(pid) = self.pid.and_then(|p| i32::try_from(p).ok())
            && let Some(pid) = rustix::process::Pid::from_raw(pid)
        {
            let _ = rustix::process::kill_process_group(pid, signal);
        }
    }
}

impl Drop for GroupGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        self.signal(rustix::process::Signal::KILL);
        #[cfg(windows)]
        if let Some(job) = &self.job {
            job.terminate();
        }
    }
}

/// The job object of a process (Windows): it holds the process and the children it
/// starts, and kills them all when terminated or closed.
#[cfg(windows)]
#[allow(unsafe_code, reason = "calls to the Win32 job object API")]
mod job {
    use std::os::windows::io::RawHandle;

    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::Console::{CTRL_BREAK_EVENT, GenerateConsoleCtrlEvent};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject, TerminateJobObject,
    };

    /// The handle of a job object, kept as an integer so that the guard is `Send`.
    pub(super) struct Job(isize);

    impl Job {
        /// Creates a job that kills its processes when closed, and puts the process in it.
        /// A child the process started before this call is outside the job.
        pub(super) fn assign(process: RawHandle) -> Option<Self> {
            // SAFETY: no security attributes and no name: both may be null.
            let handle = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
            if handle.is_null() {
                return None;
            }
            let job = Self(handle as isize);
            let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            let size = u32::try_from(size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>()).ok()?;
            // SAFETY: `job` is a job handle just created; `info` is a valid structure of the
            // class and size given, alive for the call.
            let limited = unsafe {
                SetInformationJobObject(
                    job.handle(),
                    JobObjectExtendedLimitInformation,
                    std::ptr::from_ref(&info).cast(),
                    size,
                )
            };
            // SAFETY: `job` is a valid job handle, and `process` the handle of a running
            // child, owned by its `Child`, which outlives the call.
            let assigned = unsafe { AssignProcessToJobObject(job.handle(), process as HANDLE) };
            (limited != 0 && assigned != 0).then_some(job)
        }

        fn handle(&self) -> HANDLE {
            self.0 as HANDLE
        }

        /// Kills every process of the job.
        pub(super) fn terminate(&self) {
            // SAFETY: the handle is a valid job handle until `drop`.
            unsafe { TerminateJobObject(self.handle(), 1) };
        }
    }

    impl Drop for Job {
        fn drop(&mut self) {
            // SAFETY: the handle is a valid job handle, closed once, here.
            unsafe { CloseHandle(self.handle()) };
        }
    }

    /// Sends `CTRL_BREAK` to the process group of `pid` (a process started with
    /// `CREATE_NEW_PROCESS_GROUP`); without effect for a process without a console.
    pub(super) fn ctrl_break(pid: u32) {
        // SAFETY: a plain call with two integers.
        unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid) };
    }
}

fn read_output(path: &Path, max: usize) -> HandlerResult {
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return HandlerResult::Ok(Output::new());
        }
        Err(e) => return HandlerResult::InvalidOutput(format!("cannot read the output file: {e}")),
    };
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return HandlerResult::Ok(Output::new());
    }
    // The file holds the summary and the data: its size bounds the data with some room.
    if bytes.len() > max + limits::SHORT_TEXT_BYTES * 4 + 64 {
        return HandlerResult::OutputTooLarge;
    }
    let value: Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(e) => return HandlerResult::InvalidOutput(format!("the output file is not JSON: {e}")),
    };
    let Value::Object(mut map) = value else {
        return HandlerResult::InvalidOutput("the output file is not a JSON object".to_owned());
    };
    let summary = match map.remove("summary") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s),
        Some(_) => return HandlerResult::InvalidOutput("`summary` is not a string".to_owned()),
    };
    let data = map.remove("data").filter(|d| !d.is_null());
    if !map.is_empty() {
        return HandlerResult::InvalidOutput(
            "the output object holds fields other than `summary` and `data`".to_owned(),
        );
    }
    let mut output = Output::new();
    output.summary = summary;
    output.data = data;
    HandlerResult::Ok(output)
}

/// Runs one attempt of a process task.
pub(crate) async fn run(p: ProcessRun<'_>) -> HandlerResult {
    let out_dir = match OutputDir::create(&p.run_id, p.attempt) {
        Ok(d) => d,
        Err(e) => {
            return HandlerResult::Err(TaskError::Retryable(format!(
                "cannot create the output directory: {e}"
            )));
        }
    };
    let mut cmd = tokio::process::Command::new(&p.spec.program);
    cmd.args(p.spec.build_args(p.params, p.schema));
    cmd.env_clear();
    for (name, value) in std::env::vars_os() {
        if let Some(n) = name.to_str()
            && p.spec.inherits(n)
            && !n.starts_with("TASKFAB_")
        {
            cmd.env(&name, value);
        }
    }
    for (name, value) in &p.spec.env {
        cmd.env(name, value);
    }
    for (name, param) in &p.spec.env_params {
        if let Some(v) = ProcessSpec::lookup(p.params, p.schema, param) {
            cmd.env(name, param_text(v));
        }
    }
    cmd.env(OUTPUT_VAR, out_dir.file());
    cmd.env(RUN_ID_VAR, &p.run_id);
    cmd.env(ATTEMPT_VAR, p.attempt.to_string());
    if let Some(dir) = &p.spec.working_dir {
        cmd.current_dir(dir);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    #[cfg(windows)]
    {
        // CREATE_NEW_PROCESS_GROUP: the process and its children can be signalled apart.
        cmd.creation_flags(0x0000_0200);
    }
    let name = p.spec.program_name();
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return HandlerResult::Err(TaskError::Permanent(format!("cannot start {name}: {e}")));
        }
    };
    let guard = GroupGuard::new(&child);
    let target = format!("process:{name}");
    let stdout = child
        .stdout
        .take()
        .map(|s| tokio::spawn(pump(s, LogLevel::Info, p.log.clone(), target.clone())));
    let stderr = child
        .stderr
        .take()
        .map(|s| tokio::spawn(pump(s, LogLevel::Warn, p.log.clone(), target.clone())));

    let status = tokio::select! {
        status = child.wait() => status,
        () = p.token.cancelled() => {
            // Cooperative first; the engine aborts this task after the grace, and the
            // guard then kills the group or job.
            guard.terminate();
            child.wait().await
        }
    };
    // Let the readers drain what the process wrote before it exited.
    for reader in [stdout, stderr].into_iter().flatten() {
        let _ = tokio::time::timeout(Duration::from_secs(5), reader).await;
    }
    drop(guard);
    let status = match status {
        Ok(s) => s,
        Err(e) => {
            return HandlerResult::Err(TaskError::Retryable(format!(
                "cannot wait for {name}: {e}"
            )));
        }
    };
    match status.code() {
        Some(0) => read_output(&out_dir.file(), p.max_output_bytes),
        Some(code) => match p.spec.exit_outcome(code) {
            ExitOutcome::Retryable => HandlerResult::Err(TaskError::Retryable(format!(
                "{name} exited with code {code}"
            ))),
            ExitOutcome::Permanent => HandlerResult::Err(TaskError::Permanent(format!(
                "{name} exited with code {code}"
            ))),
        },
        None if p.token.is_cancelled() => HandlerResult::Err(TaskError::Cancelled),
        None => HandlerResult::Err(TaskError::Retryable(format!(
            "{name} was killed by a signal"
        ))),
    }
}

#[cfg(test)]
#[allow(clippy::single_range_in_vec_init, reason = "exit code lists")]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema() -> Value {
        json!({"properties": {
            "day": {"type": "string"},
            "n": {"type": "integer", "default": 3},
            "opt": {"type": "string"},
            "pw": {"type": "string", "writeOnly": true},
        }})
    }

    #[test]
    fn arguments_follow_their_definitions() {
        let spec = ProcessSpec::new("/bin/report")
            .arg("--day")
            .arg_param("day")
            .arg_template("--n={n}")
            .arg_template("--opt={opt}")
            .arg_template("{{literal}}");
        let s = schema();
        spec.validate(Some(&s)).unwrap();
        assert_eq!(
            spec.build_args(&json!({"day": "2026-12-08"}), Some(&s)),
            ["--day", "2026-12-08", "--n=3", "{literal}"]
        );
        assert_eq!(
            spec.build_args(&json!({"day": null, "opt": {"a": 1}}), Some(&s)),
            ["--day", "", "--n=3", "--opt={\"a\":1}", "{literal}"]
        );
    }

    #[test]
    fn leading_dashes_are_refused_before_end_of_options_only() {
        let spec = ProcessSpec::new("/bin/x")
            .arg_param("day")
            .end_of_options()
            .arg_param("opt");
        let s = schema();
        assert_eq!(
            spec.check_params(&json!({"day": "-rf", "opt": "-x"}), Some(&s))
                .len(),
            1
        );
        assert!(
            spec.check_params(&json!({"day": "ok", "opt": "-x"}), Some(&s))
                .is_empty()
        );
    }

    #[test]
    fn definitions_are_checked() {
        let s = schema();
        let bad = [
            ProcessSpec::new("x").arg_template("{day}"),
            ProcessSpec::new("x").arg_template("--x={nope}"),
            ProcessSpec::new("x").env("TASKFAB_X", "1"),
            ProcessSpec::new("x").env_param("TASKFAB_PW", "pw"),
            ProcessSpec::new("x").permanent_exit_codes([0..=2]),
            ProcessSpec::new("x")
                .permanent_exit_codes([2..=5])
                .retryable_exit_codes([5..=6]),
            ProcessSpec::new("x").arg_template("--x={day"),
        ];
        for spec in bad {
            assert!(spec.validate(Some(&s)).is_err(), "{spec:?} was accepted");
        }
        assert!(
            ProcessSpec::new("x")
                .env_param("PW", "pw")
                .validate(Some(&s))
                .is_ok()
        );
    }

    #[test]
    fn exit_codes_follow_the_lists() {
        let spec = ProcessSpec::new("x")
            .permanent_exit_codes([2..=2, 64..=78])
            .retryable_exit_codes([75..=75]);
        assert!(spec.validate(None).is_err(), "75 is in both lists");
        let spec = ProcessSpec::new("x")
            .permanent_exit_codes([2..=2, 64..=74])
            .default_exit_outcome(ExitOutcome::Permanent)
            .retryable_exit_codes([75..=75]);
        assert_eq!(spec.exit_outcome(2), ExitOutcome::Permanent);
        assert_eq!(spec.exit_outcome(75), ExitOutcome::Retryable);
        assert_eq!(spec.exit_outcome(1), ExitOutcome::Permanent);
    }

    #[test]
    fn the_default_environment_is_a_short_list() {
        let spec = ProcessSpec::new("x");
        assert!(spec.inherits("PATH"));
        assert!(!spec.inherits("TASKFAB_TOKEN"));
        assert!(!spec.inherits("AWS_SECRET_ACCESS_KEY"));
        #[cfg(unix)]
        assert!(spec.inherits("LC_ALL"));
    }
}
