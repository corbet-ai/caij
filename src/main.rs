//! `caij` CLI: submit, list, show, transition, and bind jobs over the journal.

#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Result, bail};
use clap::{Parser, Subcommand, ValueEnum};

use caij::{Job, JobState};

/// Jobs: durable records of submitted orders with a polled lifecycle.
#[derive(Parser)]
#[command(name = "caij", version)]
struct Cli {
    /// Jobs journal (JSONL). Created on first submit.
    #[arg(long, global = true, default_value = "jobs.jsonl")]
    journal: PathBuf,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Clone, Copy, ValueEnum)]
enum CliState {
    Queued,
    Running,
    Landed,
    Fixed,
    Failed,
    Cancelled,
}

impl From<CliState> for JobState {
    fn from(state: CliState) -> Self {
        match state {
            CliState::Queued => Self::Queued,
            CliState::Running => Self::Running,
            CliState::Landed => Self::Landed,
            CliState::Fixed => Self::Fixed,
            CliState::Failed => Self::Failed,
            CliState::Cancelled => Self::Cancelled,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum TransitionAction {
    Start,
    Land,
    Fix,
    Fail,
    Cancel,
}

#[derive(Subcommand)]
enum Cmd {
    /// Submit a new queued job to the journal (never runs anything).
    Submit {
        /// Order kind (lowercase, e.g. generate).
        #[arg(long)]
        kind: String,
        /// Declared tier, copied verbatim.
        #[arg(long, default_value = "")]
        tier: String,
        /// Declared zone, copied verbatim.
        #[arg(long, default_value = "")]
        zone: String,
        /// Declared price limit, copied verbatim.
        #[arg(long, default_value = "")]
        price_limit: String,
        /// Declared order type, copied verbatim.
        #[arg(long = "type", default_value = "")]
        order_type: String,
        /// Explicit job id (defaults to job-<submitted_at>-<pid>).
        #[arg(long)]
        id: Option<String>,
        /// Bind an order id before submitting.
        #[arg(long)]
        bind: Option<String>,
        /// Print the job as a single JSON object.
        #[arg(long)]
        json: bool,
    },
    /// List jobs from the journal.
    List {
        /// Filter by lifecycle state.
        #[arg(long, value_enum)]
        state: Option<CliState>,
        /// Print jobs as a JSON array.
        #[arg(long)]
        json: bool,
    },
    /// Show one job by id.
    Show {
        /// Job id to inspect.
        job_id: String,
        /// Print the job as a single JSON object.
        #[arg(long)]
        json: bool,
    },
    /// Transition a job to a new lifecycle state.
    Transition {
        /// Job id to transition.
        job_id: String,
        /// Transition action.
        #[arg(value_enum)]
        action: TransitionAction,
        /// Structured failure kind (required for fail, rejected for other actions).
        #[arg(long)]
        error_kind: Option<String>,
        /// Print the updated job as a single JSON object.
        #[arg(long)]
        json: bool,
    },
    /// Bind an order id onto an already-submitted job.
    Bind {
        /// Job id to bind.
        job_id: String,
        /// Order id to record (`cai run` order id when known).
        order_id: String,
        /// Print the bound job as a single JSON object.
        #[arg(long)]
        json: bool,
    },
}

fn run(cli: Cli) -> Result<ExitCode> {
    match cli.command {
        Cmd::Submit {
            kind,
            tier,
            zone,
            price_limit,
            order_type,
            id,
            bind,
            json,
        } => {
            let now = caij::now_secs();
            let job_id = id.unwrap_or_else(|| format!("job-{now}-{}", std::process::id()));
            let mut job = Job::new(&job_id, &kind, &tier, &zone, &price_limit, &order_type, now)?;
            if let Some(order_id) = bind {
                job.bind_order(&order_id)?;
            }
            caij::submit_guarded(&cli.journal, &job)?;
            if json {
                println!("{}", serde_json::to_string(&job)?);
            } else {
                println!("submitted {} ({})", job.job_id, job.state.as_str());
            }
        }
        Cmd::List { state, json } => {
            let jobs = match state {
                Some(s) => caij::list_by_state(&cli.journal, s.into())?,
                None => caij::load(&cli.journal)?,
            };
            if json {
                println!("{}", serde_json::to_string(&jobs)?);
            } else {
                for job in jobs {
                    let tier = if job.tier.is_empty() {
                        "-"
                    } else {
                        job.tier.as_str()
                    };
                    if job.error_kind.is_empty() {
                        println!(
                            "{}  {}  {}/{}  attempts={}  order={}",
                            job.job_id,
                            job.state.as_str(),
                            job.kind,
                            tier,
                            job.attempts,
                            job.order_id
                        );
                    } else {
                        println!(
                            "{}  {}  {}/{}  attempts={}  order={}  error={}",
                            job.job_id,
                            job.state.as_str(),
                            job.kind,
                            tier,
                            job.attempts,
                            job.order_id,
                            job.error_kind
                        );
                    }
                }
            }
        }
        Cmd::Show { job_id, json } => {
            let Some(job) = caij::load_one(&cli.journal, &job_id)? else {
                bail!("unknown job {job_id}");
            };
            if json {
                println!("{}", serde_json::to_string(&job)?);
            } else {
                let updated = job
                    .updated_at
                    .map(|ts| ts.to_string())
                    .unwrap_or_else(|| "-".to_string());
                let error_kind = if job.error_kind.is_empty() {
                    "-"
                } else {
                    job.error_kind.as_str()
                };
                println!("job_id={}", job.job_id);
                println!("state={}", job.state.as_str());
                println!("order_id={}", job.order_id);
                println!("kind={}", job.kind);
                println!("tier={}", job.tier);
                println!("zone={}", job.zone);
                println!("price_limit={}", job.price_limit);
                println!("order_type={}", job.order_type);
                println!("attempts={}", job.attempts);
                println!("submitted_at={}", job.submitted_at);
                println!("updated_at={updated}");
                println!("error_kind={error_kind}");
            }
        }
        Cmd::Transition {
            job_id,
            action,
            error_kind,
            json,
        } => {
            if action == TransitionAction::Fail {
                match error_kind.as_deref() {
                    Some(k) if !k.trim().is_empty() => {}
                    _ => {
                        eprintln!("error: --error-kind is required when action is fail");
                        return Ok(ExitCode::from(2));
                    }
                }
            } else if error_kind.is_some() {
                eprintln!("error: --error-kind is only allowed when action is fail");
                return Ok(ExitCode::from(2));
            }
            let job = caij::transition_guarded(&cli.journal, &job_id, |job| {
                let now = caij::now_secs();
                match action {
                    TransitionAction::Start => job.start_attempt(now)?,
                    TransitionAction::Land => job.land(now)?,
                    TransitionAction::Fix => job.fix(now)?,
                    TransitionAction::Fail => job.fail(error_kind.as_deref().unwrap_or(""), now)?,
                    TransitionAction::Cancel => job.cancel(now)?,
                }
                Ok(())
            })?;
            if json {
                println!("{}", serde_json::to_string(&job)?);
            } else {
                println!("transitioned {} -> {}", job.job_id, job.state.as_str());
            }
        }
        Cmd::Bind {
            job_id,
            order_id,
            json,
        } => {
            let job = caij::bind_guarded(&cli.journal, &job_id, &order_id)?;
            if json {
                println!("{}", serde_json::to_string(&job)?);
            } else {
                println!("bound {} order={}", job.job_id, job.order_id);
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err:#}");
            ExitCode::from(1)
        }
    }
}
