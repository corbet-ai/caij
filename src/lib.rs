//! `caij`: durable job records — one order submission and its polled lifecycle.
//!
//! A job survives the process that submitted it. It is stored as a full
//! snapshot in an append-only JSONL journal (one line per append, folded by
//! job id with the last line winning on load), so a caller can submit work,
//! poll its state later, and see the attempt count so far. The journal is
//! written and read through `cfrgl::journal` as state (see there for what
//! holds when a writer dies or two write at once). Slots, waiting,
//! per-attempt run records, and verdicts belong to sibling letters; this crate
//! only records the job above them and never interprets order fields beyond
//! copying them verbatim from the submission.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, bail};
use cfrgl::journal::{Contents, Journal, Locked};
use serde::{Deserialize, Serialize};

/// Lifecycle of one job. `landed`, `fixed`, `failed`, `cancelled` are terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum JobState {
    /// Submitted, waiting for its first attempt.
    Queued,
    /// At least one attempt has started.
    Running,
    /// Terminal: the result landed.
    Landed,
    /// Terminal: the result was fixed.
    Fixed,
    /// Terminal: the job failed with a structured `error_kind`.
    Failed,
    /// Terminal: the job was cancelled before landing.
    Cancelled,
}

impl JobState {
    /// Whether this state is terminal (no further transitions are allowed).
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Landed | Self::Fixed | Self::Failed | Self::Cancelled
        )
    }

    /// The kebab-case name of this state, as stored in the journal.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Landed => "landed",
            Self::Fixed => "fixed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

/// One durable job: one order submission and its lifecycle so far.
///
/// Stored fields only — `kind`/`tier`/`zone`/`price_limit`/`order_type` are the
/// order's declared values copied verbatim (opaque strings); `cai-m` stays the
/// single owner of order semantics and `caij` never interprets them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Job {
    /// Unique id of this job.
    pub job_id: String,
    /// Current lifecycle state.
    pub state: JobState,
    /// Order this job was submitted with (`cai run` order id when known; the
    /// job id itself until an order id is bound via `bind_order`).
    pub order_id: String,
    /// Order kind, lowercase data (e.g. `generate`, `understand`).
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    /// Declared tier, copied verbatim (empty when not declared).
    pub tier: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    /// Declared zone, copied verbatim (empty when not declared).
    pub zone: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    /// Declared price limit, copied verbatim (empty when not declared).
    pub price_limit: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    /// Declared order type, copied verbatim (empty when not declared).
    pub order_type: String,
    /// Number of attempts started (incremented by `start_attempt`).
    pub attempts: u32,
    /// Epoch seconds of submission.
    pub submitted_at: u64,
    /// Epoch seconds of the last transition; absent only on the submit line.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<u64>,
    /// Structured failure kind when `state == Failed` (e.g. "gate", "harness",
    /// "timeout", "no-eligible"); never free text from a harness. Empty otherwise.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error_kind: String,
}

impl Job {
    /// Create a fresh `Queued` job for one order submission.
    ///
    /// `order_id` starts as the job id itself until an order id is bound via
    /// [`Self::bind_order`]. The declared order fields are copied verbatim.
    pub fn new(
        job_id: &str,
        kind: &str,
        tier: &str,
        zone: &str,
        price_limit: &str,
        order_type: &str,
        now_secs: u64,
    ) -> Result<Self> {
        let job = Self {
            job_id: job_id.to_owned(),
            state: JobState::Queued,
            order_id: job_id.to_owned(),
            kind: kind.to_owned(),
            tier: tier.to_owned(),
            zone: zone.to_owned(),
            price_limit: price_limit.to_owned(),
            order_type: order_type.to_owned(),
            attempts: 0,
            submitted_at: now_secs,
            updated_at: None,
            error_kind: String::new(),
        };
        job.validate()?;
        Ok(job)
    }

    /// Replace the order id. Allowed only while `Queued` or `Running`.
    pub fn bind_order(&mut self, order_id: &str) -> Result<()> {
        if self.state.is_terminal() {
            bail!(
                "cannot bind order id in state {}: job is terminal",
                self.state.as_str()
            );
        }
        let candidate = Self {
            order_id: order_id.to_owned(),
            ..self.clone()
        };
        candidate.validate()?;
        self.order_id = order_id.to_owned();
        Ok(())
    }

    /// Start an attempt: `Queued -> Running` or `Running -> Running` (retry).
    ///
    /// Increments the attempt count and stamps `updated_at`. Errors from any
    /// terminal state.
    pub fn start_attempt(&mut self, now_secs: u64) -> Result<()> {
        match self.state {
            JobState::Queued | JobState::Running => {
                let mut candidate = self.clone();
                candidate.state = JobState::Running;
                candidate.attempts = candidate
                    .attempts
                    .checked_add(1)
                    .context("job attempts overflow")?;
                candidate.updated_at = Some(now_secs);
                candidate.validate()?;
                *self = candidate;
                Ok(())
            }
            JobState::Landed | JobState::Fixed | JobState::Failed | JobState::Cancelled => {
                bail!("cannot start an attempt from state {}", self.state.as_str())
            }
        }
    }

    /// Land the job: `Queued`/`Running` -> `Landed`.
    pub fn land(&mut self, now_secs: u64) -> Result<()> {
        self.finish(JobState::Landed, "", now_secs)
    }

    /// Fix the job: `Queued`/`Running` -> `Fixed`.
    pub fn fix(&mut self, now_secs: u64) -> Result<()> {
        self.finish(JobState::Fixed, "", now_secs)
    }

    /// Fail the job: `Queued`/`Running` -> `Failed` with a structured `error_kind`.
    pub fn fail(&mut self, error_kind: &str, now_secs: u64) -> Result<()> {
        self.finish(JobState::Failed, error_kind, now_secs)
    }

    /// Cancel the job: `Queued`/`Running` -> `Cancelled`.
    pub fn cancel(&mut self, now_secs: u64) -> Result<()> {
        self.finish(JobState::Cancelled, "", now_secs)
    }

    fn finish(&mut self, target: JobState, error_kind: &str, now_secs: u64) -> Result<()> {
        match self.state {
            JobState::Queued | JobState::Running => {
                let mut candidate = self.clone();
                candidate.state = target;
                candidate.updated_at = Some(now_secs);
                candidate.error_kind = error_kind.to_owned();
                candidate.validate()?;
                *self = candidate;
                Ok(())
            }
            JobState::Landed | JobState::Fixed | JobState::Failed | JobState::Cancelled => {
                bail!(
                    "cannot transition from state {} to {}",
                    self.state.as_str(),
                    target.as_str()
                )
            }
        }
    }

    fn validate(&self) -> Result<()> {
        check_id("job_id", &self.job_id)?;
        check_id("order_id", &self.order_id)?;
        if self.kind.trim().is_empty() {
            bail!("job kind must not be empty");
        }
        if self.kind.chars().count() > 64 {
            bail!("job kind must be at most 64 chars");
        }
        if !self.kind.chars().all(|c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || c == '.' || c == '_' || c == '-'
        }) {
            bail!("job kind must match [a-z0-9._-]+");
        }
        check_opaque("tier", &self.tier)?;
        check_opaque("zone", &self.zone)?;
        check_opaque("price_limit", &self.price_limit)?;
        check_opaque("order_type", &self.order_type)?;
        if self.attempts > 10_000 {
            bail!("job attempts must be at most 10000");
        }
        if self.state == JobState::Failed && self.error_kind.is_empty() {
            bail!("job error_kind must not be empty when state is failed");
        }
        if self.state != JobState::Failed && !self.error_kind.is_empty() {
            bail!("job error_kind is only allowed when state is failed");
        }
        if !self.error_kind.is_empty() {
            if self.error_kind.chars().count() > 64 {
                bail!("job error_kind must be at most 64 chars");
            }
            if !self.error_kind.chars().all(|c| {
                c.is_ascii_lowercase() || c.is_ascii_digit() || c == '.' || c == '_' || c == '-'
            }) {
                bail!("job error_kind must match [a-z0-9._-]+");
            }
        }
        Ok(())
    }
}

fn check_id(field: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    if value.chars().count() > 128 {
        bail!("{field} must be at most 128 chars");
    }
    if !value
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-')
    {
        bail!("{field} must match [A-Za-z0-9._-]+");
    }
    Ok(())
}

fn check_opaque(field: &str, value: &str) -> Result<()> {
    if value.chars().count() > 64 {
        bail!("{field} must be at most 64 chars");
    }
    if !value.chars().all(|c| c.is_ascii_graphic()) {
        bail!("{field} must be visible ASCII without whitespace");
    }
    Ok(())
}

/// Current Unix epoch time in seconds.
pub fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// The jobs journal at `path`.
fn journal(path: &Path) -> Journal {
    Journal::state(path)
}

/// Append one job snapshot line within the writers' turn.
fn append_locked(turn: &mut Locked<'_>, job: &Job) -> Result<()> {
    job.validate()?;
    turn.append(serde_json::to_string(job)?)?;
    Ok(())
}

/// Append one full job snapshot as a JSON line to `path`, under the journal's
/// lock, fsynced before release. Never rewrites an earlier record.
pub fn append(path: &Path, job: &Job) -> Result<()> {
    job.validate()?;
    append_locked(&mut journal(path).lock()?, job)
}

/// Submit a fresh job: rejects duplicate ids and requires `Queued` with zero
/// attempts under the journal lock, then appends it.
pub fn submit(path: &Path, job: &Job) -> Result<()> {
    submit_guarded(path, job)
}

/// Submit a fresh job, checking the id for duplicates under the journal lock.
///
/// The duplicate check, the fresh-job precondition, and the append (fsynced
/// before release) all happen inside one lock acquisition, so two concurrent
/// submitters cannot both pass the duplicate check.
pub fn submit_guarded(path: &Path, job: &Job) -> Result<()> {
    job.validate()?;
    let journal = journal(path);
    let mut turn = journal.lock()?;
    if fold(path, turn.read(parse_job)?)?
        .into_iter()
        .any(|existing| existing.job_id == job.job_id)
    {
        bail!("job {} already exists", job.job_id);
    }
    if job.state != JobState::Queued || job.attempts != 0 {
        bail!(
            "job {} cannot be submitted in state {} with {} attempt(s)",
            job.job_id,
            job.state.as_str(),
            job.attempts
        );
    }
    append_locked(&mut turn, job)
}

/// Load the one job `job_id`, apply `f` to it, and append the result, all
/// under one journal lock acquisition (fsynced before release).
///
/// Bails `unknown job <id>` when the id is absent. Returns the updated job.
/// `f` must not read or write this journal: its lock is taken.
pub fn transition_guarded(
    path: &Path,
    job_id: &str,
    f: impl FnOnce(&mut Job) -> Result<()>,
) -> Result<Job> {
    check_id("job_id", job_id)?;
    let journal = journal(path);
    let mut turn = journal.lock()?;
    let mut job = fold(path, turn.read(parse_job)?)?
        .into_iter()
        .find(|existing| existing.job_id == job_id)
        .with_context(|| format!("unknown job {job_id}"))?;
    f(&mut job)?;
    job.validate()?;
    append_locked(&mut turn, &job)?;
    Ok(job)
}

/// Bind `order_id` onto job `job_id` and append the updated snapshot, all
/// under one journal lock acquisition (fsynced before release).
///
/// Allowed only while the job is `queued` or `running` ([`Job::bind_order`]
/// refuses in terminal states). Bails `unknown job <id>` when absent.
///
/// Unlike [`submit_guarded`], this appends a snapshot even when `order_id`
/// already equals the job's current `order_id` so callers can rely on the
/// persisted round-trip returning the bound job.
pub fn bind_guarded(path: &Path, job_id: &str, order_id: &str) -> Result<Job> {
    check_id("job_id", job_id)?;
    let journal = journal(path);
    let mut turn = journal.lock()?;
    let mut job = fold(path, turn.read(parse_job)?)?
        .into_iter()
        .find(|existing| existing.job_id == job_id)
        .with_context(|| format!("unknown job {job_id}"))?;
    job.bind_order(order_id)?;
    job.validate()?;
    append_locked(&mut turn, &job)?;
    Ok(job)
}

/// One journal line as a job.
fn parse_job(line: &[u8]) -> Result<Job> {
    let job: Job = serde_json::from_slice(line).context("malformed JSON line")?;
    job.validate().context("invalid job record")?;
    Ok(job)
}

/// The jobs of the journal at `path`: snapshots folded by job id (last line
/// wins), sorted by `(submitted_at, job_id)`. A damaged line is an error.
fn fold(path: &Path, contents: Contents<Job>) -> Result<Vec<Job>> {
    if let Some(damaged) = contents.damaged.first() {
        bail!("{}:{}: {}", path.display(), damaged.line, damaged.reason);
    }
    let by_id: BTreeMap<String, Job> = contents
        .records
        .into_iter()
        .map(|job| (job.job_id.clone(), job))
        .collect();
    let mut jobs: Vec<Job> = by_id.into_values().collect();
    jobs.sort_by(|a, b| {
        a.submitted_at
            .cmp(&b.submitted_at)
            .then_with(|| a.job_id.cmp(&b.job_id))
    });
    Ok(jobs)
}

/// Load every job from `path`, folding snapshots by job id (last line wins).
///
/// Every whole line is validated; a malformed one errors with `path:line`
/// context. An unfinished last line is left out with a warning. A missing file
/// yields an empty vec. Results are sorted by `(submitted_at, job_id)`.
pub fn load(path: &Path) -> Result<Vec<Job>> {
    fold(path, journal(path).read(parse_job)?)
}

/// Load the one job with `job_id` from `path` (`None` when absent).
pub fn load_one(path: &Path, job_id: &str) -> Result<Option<Job>> {
    check_id("job_id", job_id)?;
    Ok(load(path)?.into_iter().find(|job| job.job_id == job_id))
}

/// Load every job in `state` from `path`, in `(submitted_at, job_id)` order.
pub fn list_by_state(path: &Path, state: JobState) -> Result<Vec<Job>> {
    Ok(load(path)?
        .into_iter()
        .filter(|job| job.state == state)
        .collect())
}

/// What a test holds to stand in for another writer: the lock file that
/// `cfrgl::journal` takes turns through.
#[cfg(test)]
fn journal_lock_path(path: &Path) -> std::path::PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    name.into()
}

#[cfg(test)]
fn lock_exclusive(file: &std::fs::File) -> Result<()> {
    file.lock().context("cannot lock journal")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(job_id: &str, now_secs: u64) -> Job {
        Job::new(job_id, "generate", "free", "local", "", "", now_secs).unwrap()
    }

    #[test]
    fn now_secs_is_positive() {
        assert!(now_secs() > 0);
    }

    #[test]
    fn new_defaults() {
        let job = sample("job-1", 100);
        assert_eq!(job.state, JobState::Queued);
        assert_eq!(job.order_id, "job-1");
        assert_eq!(job.attempts, 0);
        assert_eq!(job.updated_at, None);
        assert_eq!(job.submitted_at, 100);
        assert_eq!(job.error_kind, "");
        assert!(!job.state.is_terminal());
        assert_eq!(JobState::Failed.as_str(), "failed");
    }

    #[test]
    fn validation_rejects_bad_fields() {
        assert!(Job::new("", "generate", "", "", "", "", 1).is_err());
        assert!(Job::new("job 1", "generate", "", "", "", "", 1).is_err());
        assert!(Job::new("job/1", "generate", "", "", "", "", 1).is_err());
        assert!(Job::new("job-1", "", "", "", "", "", 1).is_err());
        assert!(Job::new("job-1", "Generate", "", "", "", "", 1).is_err());
        assert!(Job::new("job-1", "gen erate", "", "", "", "", 1).is_err());
        assert!(Job::new("job-1", "generate", "tier with space", "", "", "", 1).is_err());
        let mut job = sample("job-1", 1);
        job.start_attempt(2).unwrap();
        let err = job.fail("gate failed badly", 3).unwrap_err();
        assert!(err.to_string().contains("error_kind"), "{err}");
    }

    #[test]
    fn attempts_overflow_rejected_on_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.jsonl");
        std::fs::write(
            &path,
            "{\"job_id\":\"job-1\",\"state\":\"queued\",\"order_id\":\"job-1\",\
             \"kind\":\"generate\",\"attempts\":10001,\"submitted_at\":1}\n",
        )
        .unwrap();
        assert!(load(&path).is_err());
    }

    #[test]
    fn happy_path_submit_run_land() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.jsonl");
        let mut job = sample("job-1", 100);
        submit(&path, &job).unwrap();
        let lines = std::fs::read_to_string(&path).unwrap().lines().count();
        assert_eq!(lines, 1);

        job.start_attempt(110).unwrap();
        append(&path, &job).unwrap();
        job.land(120).unwrap();
        append(&path, &job).unwrap();

        let loaded = load_one(&path, "job-1").unwrap().unwrap();
        assert_eq!(loaded.state, JobState::Landed);
        assert_eq!(loaded.attempts, 1);
        assert_eq!(loaded.updated_at, Some(120));
        assert!(loaded.state.is_terminal());
        assert_eq!(load(&path).unwrap().len(), 1);
    }

    #[test]
    fn bind_order_only_before_terminal() {
        let mut job = sample("job-1", 100);
        job.bind_order("order-42").unwrap();
        assert_eq!(job.order_id, "order-42");
        job.start_attempt(110).unwrap();
        job.bind_order("order-43").unwrap();
        assert_eq!(job.order_id, "order-43");
        job.land(120).unwrap();
        assert!(job.bind_order("order-44").is_err());
    }

    #[test]
    fn illegal_transitions_error() {
        let mut landed = sample("job-1", 100);
        landed.land(110).unwrap();
        assert!(landed.land(120).is_err());
        assert!(landed.start_attempt(120).is_err());
        assert!(landed.fail("gate", 120).is_err());

        let mut failed = sample("job-2", 100);
        failed.fail("gate", 110).unwrap();
        assert!(failed.cancel(120).is_err());

        let mut cancelled = sample("job-3", 100);
        cancelled.cancel(110).unwrap();
        assert!(cancelled.start_attempt(120).is_err());
        assert!(cancelled.fix(120).is_err());
    }

    #[test]
    fn retry_increments_attempts_and_stays_running() {
        let mut job = sample("job-1", 100);
        job.start_attempt(110).unwrap();
        job.start_attempt(120).unwrap();
        assert_eq!(job.attempts, 2);
        assert_eq!(job.state, JobState::Running);
        assert_eq!(job.updated_at, Some(120));
    }

    #[test]
    fn load_missing_and_corrupt_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.jsonl");
        assert!(load(&path).unwrap().is_empty());
        assert_eq!(load_one(&path, "job-1").unwrap(), None);

        let mut job = sample("job-1", 100);
        submit(&path, &job).unwrap();
        job.start_attempt(110).unwrap();
        append(&path, &job).unwrap();
        let mut text = std::fs::read_to_string(&path).unwrap();
        text.push_str("{not json}\n");
        std::fs::write(&path, text).unwrap();
        let err = load(&path).unwrap_err();
        assert!(
            err.to_string().contains(":3:"),
            "error should name line 3: {err}"
        );
    }

    #[test]
    fn list_by_state_filters_and_orders() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.jsonl");

        let mut landed = sample("job-a", 300);
        submit(&path, &landed).unwrap();
        landed.start_attempt(310).unwrap();
        landed.land(320).unwrap();
        append(&path, &landed).unwrap();

        let queued = sample("job-b", 100);
        submit(&path, &queued).unwrap();

        let mut failed = sample("job-c", 200);
        submit(&path, &failed).unwrap();
        failed.fail("gate", 210).unwrap();
        append(&path, &failed).unwrap();

        let landed_rows = list_by_state(&path, JobState::Landed).unwrap();
        assert_eq!(landed_rows.len(), 1);
        assert_eq!(landed_rows[0].job_id, "job-a");

        let queued_rows = list_by_state(&path, JobState::Queued).unwrap();
        assert_eq!(queued_rows.len(), 1);
        assert_eq!(queued_rows[0].job_id, "job-b");

        let failed_rows = list_by_state(&path, JobState::Failed).unwrap();
        assert_eq!(failed_rows.len(), 1);
        assert_eq!(failed_rows[0].job_id, "job-c");
        assert_eq!(failed_rows[0].error_kind, "gate");

        let all = load(&path).unwrap();
        let ids: Vec<&str> = all.iter().map(|j| j.job_id.as_str()).collect();
        assert_eq!(ids, vec!["job-b", "job-c", "job-a"]);
    }

    #[test]
    fn guarded_duplicate_and_unknown_do_not_append() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.jsonl");
        let job = sample("job-1", 100);
        submit_guarded(&path, &job).unwrap();
        let lines_before = std::fs::read_to_string(&path).unwrap().lines().count();
        assert_eq!(lines_before, 1);

        let dup = submit_guarded(&path, &job).unwrap_err();
        assert!(dup.to_string().contains("already exists"), "{dup}");
        assert_eq!(
            std::fs::read_to_string(&path).unwrap().lines().count(),
            lines_before
        );

        let unknown =
            transition_guarded(&path, "job-missing", |job| job.start_attempt(110)).unwrap_err();
        assert!(unknown.to_string().contains("unknown job"), "{unknown}");
        assert_eq!(
            std::fs::read_to_string(&path).unwrap().lines().count(),
            lines_before
        );

        let updated = transition_guarded(&path, "job-1", |job| job.start_attempt(110)).unwrap();
        assert_eq!(updated.state, JobState::Running);
        assert_eq!(updated.attempts, 1);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap().lines().count(),
            lines_before + 1
        );
    }

    #[test]
    fn concurrent_appends_never_interleave() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.jsonl");
        // Eight threads, each own one job: submit plus 24 retry snapshots = 25
        // lines per thread, 200 lines total, folding to 8 running jobs.
        let mut handles = Vec::new();
        for t in 0..8u64 {
            let thread_path = path.clone();
            handles.push(std::thread::spawn(move || {
                let job_id = format!("job-{t}");
                let mut job = Job::new(&job_id, "generate", "", "", "", "", 1000 + t).unwrap();
                submit(&thread_path, &job).unwrap();
                for i in 0..24u64 {
                    job.start_attempt(2000 + t * 100 + i).unwrap();
                    append(&thread_path, &job).unwrap();
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), 200);
        let jobs = load(&path).unwrap();
        assert_eq!(jobs.len(), 8);
        assert!(jobs.iter().all(|j| j.state == JobState::Running));
        assert!(jobs.iter().all(|j| j.attempts == 24));
    }

    #[test]
    fn transition_guarded_stamps_inside_the_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.jsonl");
        let job = sample("job-1", 100);
        submit_guarded(&path, &job).unwrap();

        // The test itself holds the journal lock, exactly as a concurrent
        // writer would, so the transition cannot proceed until it is released.
        let lock_path = journal_lock_path(&path);
        let lock_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)
            .unwrap();
        lock_exclusive(&lock_file).unwrap();

        let spawned_at = now_secs();
        let thread_path = path.clone();
        let handle = std::thread::spawn(move || {
            // Mirrors the CLI order: the clock is read inside the closure, so
            // the stamp is taken only once transition_guarded holds the lock.
            transition_guarded(&thread_path, "job-1", |job| {
                let probe = std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .write(true)
                    .open(journal_lock_path(&thread_path))
                    .unwrap();
                assert!(
                    matches!(probe.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
                    "closure ran without holding the journal lock"
                );
                job.start_attempt(now_secs())
            })
            .unwrap()
        });

        // Hold the lock until the wall clock has moved past the second the
        // thread was spawned in, so a stamp taken before the lock (at spawn)
        // is strictly older than one taken after it. Bounded: give up after
        // three seconds and let the assertion below decide.
        for _ in 0..150 {
            if now_secs() > spawned_at {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let before_release = now_secs();
        drop(lock_file);
        let updated = handle.join().unwrap();

        // Stamped after the lock was acquired, not before it.
        let stamp = updated.updated_at.expect("transition stamps updated_at");
        assert!(
            stamp >= before_release,
            "stamp {stamp} predates lock release {before_release}"
        );
        assert_eq!(updated.state, JobState::Running);
        assert_eq!(updated.attempts, 1);
    }

    #[test]
    fn bind_guarded_persists_and_refuses_terminal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.jsonl");
        let job = sample("job-1", 100);
        submit_guarded(&path, &job).unwrap();

        let bound = bind_guarded(&path, "job-1", "order-42").unwrap();
        assert_eq!(bound.order_id, "order-42");

        let loaded = load_one(&path, "job-1").unwrap().unwrap();
        assert_eq!(loaded.order_id, "order-42");
        assert_eq!(loaded.state, JobState::Queued);
        assert_eq!(loaded.attempts, 0);
        assert_eq!(loaded.submitted_at, 100);
        assert_eq!(loaded.updated_at, None);

        let lines_after_bind = std::fs::read_to_string(&path).unwrap().lines().count();
        assert_eq!(lines_after_bind, 2);

        let unknown = bind_guarded(&path, "job-missing", "order-1").unwrap_err();
        assert!(unknown.to_string().contains("unknown job"), "{unknown}");
        assert_eq!(
            std::fs::read_to_string(&path).unwrap().lines().count(),
            lines_after_bind
        );

        transition_guarded(&path, "job-1", |j| j.land(120)).unwrap();
        let lines_after_land = std::fs::read_to_string(&path).unwrap().lines().count();
        assert_eq!(lines_after_land, 3);

        let terminal_err = bind_guarded(&path, "job-1", "order-99").unwrap_err();
        assert!(
            terminal_err.to_string().contains("terminal"),
            "{terminal_err}"
        );
        assert_eq!(
            std::fs::read_to_string(&path).unwrap().lines().count(),
            lines_after_land
        );
        assert_eq!(
            load_one(&path, "job-1").unwrap().unwrap().order_id,
            "order-42"
        );
    }

    #[test]
    fn submit_rejects_duplicate_id() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.jsonl");
        let mut job = sample("job-1", 100);
        submit(&path, &job).unwrap();
        job.start_attempt(110).unwrap();
        job.land(120).unwrap();
        append(&path, &job).unwrap();

        let err = submit(&path, &sample("job-1", 200)).unwrap_err();
        assert!(err.to_string().contains("already exists"), "{err}");

        let loaded = load_one(&path, "job-1").unwrap().unwrap();
        assert_eq!(loaded.state, JobState::Landed);
        assert_eq!(loaded.attempts, 1);
    }

    #[test]
    fn error_kind_matches_failed_state() {
        let mut job = sample("job-1", 100);
        assert!(job.fail("", 110).is_err());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.jsonl");
        std::fs::write(
            &path,
            "{\"job_id\":\"job-1\",\"state\":\"failed\",\"order_id\":\"job-1\",\
             \"kind\":\"generate\",\"attempts\":1,\"submitted_at\":1,\"updated_at\":2}\n",
        )
        .unwrap();
        assert!(load(&path).is_err(), "failed without error_kind");

        std::fs::write(
            &path,
            "{\"job_id\":\"job-1\",\"state\":\"landed\",\"order_id\":\"job-1\",\
             \"kind\":\"generate\",\"attempts\":1,\"submitted_at\":1,\"updated_at\":2,\
             \"error_kind\":\"gate\"}\n",
        )
        .unwrap();
        assert!(load(&path).is_err(), "landed with error_kind");
    }

    #[test]
    fn start_attempt_rejects_attempts_overflow() {
        let mut job = sample("job-1", 100);
        job.state = JobState::Running;
        job.attempts = u32::MAX;
        assert!(job.start_attempt(110).is_err());
        assert_eq!(job.attempts, u32::MAX);
    }
}
