//! Coordinator: owns the units, authenticates workers, hands out work,
//! stores per-unit output logs, and re-queues units whose worker vanished.

use crate::proto;
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fs::{self, File};
use std::io::{BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// One unit of work: a shell command with a stable id.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnitSpec {
    /// Unit identifier (also used for the log file name after sanitizing).
    pub id: String,
    /// Shell command run by the worker via `sh -c`.
    pub cmd: String,
}

/// A job file: a name plus the list of units.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobSpec {
    /// Job name (also used for the output directory name after sanitizing).
    pub name: String,
    /// Units to execute.
    pub units: Vec<UnitSpec>,
}

impl JobSpec {
    /// Load a job from a JSON file.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read or parsed.
    pub fn load(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path)
            .with_context(|| format!("read units file {}", path.display()))?;
        let spec: Self = serde_json::from_str(&text).context("parse units file")?;
        if spec.name.trim().is_empty() {
            bail!("job name must not be empty");
        }
        Ok(spec)
    }
}

/// State of one unit in the scheduler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitState {
    /// Waiting for a worker.
    Pending,
    /// Assigned to a worker.
    Running,
    /// Finished successfully (exit code 0).
    Done,
    /// Exhausted its retry budget.
    Failed,
}

#[derive(Debug, Clone)]
struct UnitRecord {
    spec: UnitSpec,
    state: UnitState,
    worker: Option<String>,
    attempts: u32,
}

/// A unit handed to a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnitAssignment {
    /// Unit id.
    pub id: String,
    /// Shell command.
    pub cmd: String,
}

/// Aggregate scheduler counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    /// Units not yet assigned.
    pub pending: usize,
    /// Units currently assigned to a worker.
    pub running: usize,
    /// Units that exited successfully.
    pub done: usize,
    /// Units that exhausted their retry budget.
    pub failed: usize,
}

impl Counts {
    /// Total number of units.
    #[must_use]
    pub fn total(&self) -> usize {
        self.pending + self.running + self.done + self.failed
    }
}

/// Unit scheduling state machine (no I/O; unit-tested).
pub struct Scheduler {
    units: Vec<UnitRecord>,
    max_attempts: u32,
}

impl Scheduler {
    /// Create a scheduler for `units`, allowing at most `max_attempts`
    /// assignments per unit (at least 1).
    #[must_use]
    pub fn new(units: Vec<UnitSpec>, max_attempts: u32) -> Self {
        let units = units
            .into_iter()
            .map(|spec| UnitRecord {
                spec,
                state: UnitState::Pending,
                worker: None,
                attempts: 0,
            })
            .collect();
        Self {
            units,
            max_attempts: max_attempts.max(1),
        }
    }

    /// Assign the first pending unit to `worker`.
    pub fn assign(&mut self, worker: &str) -> Option<UnitAssignment> {
        let unit = self
            .units
            .iter_mut()
            .find(|u| u.state == UnitState::Pending && u.attempts < self.max_attempts)?;
        unit.state = UnitState::Running;
        unit.worker = Some(worker.to_string());
        unit.attempts += 1;
        Some(UnitAssignment {
            id: unit.spec.id.clone(),
            cmd: unit.spec.cmd.clone(),
        })
    }

    /// Record a unit exit. Success marks it done; failure returns it to the
    /// pending queue unless it has used up its attempts, in which case it is
    /// marked failed.
    pub fn finish(&mut self, id: &str, success: bool) {
        let max_attempts = self.max_attempts;
        if let Some(unit) = self.units.iter_mut().find(|u| u.spec.id == id) {
            unit.worker = None;
            if success {
                unit.state = UnitState::Done;
            } else if unit.attempts >= max_attempts {
                unit.state = UnitState::Failed;
            } else {
                unit.state = UnitState::Pending;
            }
        }
    }

    /// Return every running unit owned by `worker` to the scheduler. Units
    /// that have exhausted their attempts become failed. Returns the number
    /// of affected units.
    pub fn requeue_worker(&mut self, worker: &str) -> usize {
        let max_attempts = self.max_attempts;
        let mut count = 0;
        for unit in &mut self.units {
            if unit.state == UnitState::Running && unit.worker.as_deref() == Some(worker) {
                unit.worker = None;
                unit.state = if unit.attempts >= max_attempts {
                    UnitState::Failed
                } else {
                    UnitState::Pending
                };
                count += 1;
            }
        }
        count
    }

    /// True when every unit is either done or failed.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.units
            .iter()
            .all(|u| matches!(u.state, UnitState::Done | UnitState::Failed))
    }

    /// Current counts per state.
    #[must_use]
    pub fn counts(&self) -> Counts {
        let mut c = Counts::default();
        for unit in &self.units {
            match unit.state {
                UnitState::Pending => c.pending += 1,
                UnitState::Running => c.running += 1,
                UnitState::Done => c.done += 1,
                UnitState::Failed => c.failed += 1,
            }
        }
        c
    }
}

/// Coordinator configuration.
#[derive(Debug, Clone)]
pub struct CoordConfig {
    /// Listen address (`host:port`).
    pub bind: String,
    /// Shared secret workers must present.
    pub token: String,
    /// Job definition.
    pub job: JobSpec,
    /// Directory for per-job unit logs.
    pub out_dir: PathBuf,
    /// Maximum assignments per unit before it is marked failed.
    pub max_attempts: u32,
    /// Stop accepting once every unit is done or failed.
    pub exit_when_done: bool,
}

struct State {
    job_name: String,
    scheduler: Mutex<Scheduler>,
    out_dir: PathBuf,
}

/// Map an arbitrary id to a safe single path component.
fn log_name(raw: &str) -> String {
    let mapped: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if mapped.is_empty() {
        "unit".to_string()
    } else {
        mapped
    }
}

/// Bind `config.bind` and run the coordinator.
///
/// # Errors
///
/// Returns an error when the address cannot be bound or the output directory
/// cannot be created.
pub fn run(config: CoordConfig) -> Result<()> {
    let listener =
        TcpListener::bind(&config.bind).with_context(|| format!("bind {}", config.bind))?;
    run_listener(listener, config)
}

/// Run the coordinator on an already-bound listener (useful for embedding and
/// tests).
///
/// # Errors
///
/// Returns an error when the output directory cannot be created.
pub fn run_listener(listener: TcpListener, config: CoordConfig) -> Result<()> {
    let job_name = config.job.name.clone();
    let job_dir = config.out_dir.join(log_name(&job_name));
    fs::create_dir_all(&job_dir)?;
    let total = config.job.units.len();
    eprintln!(
        "[coord] job '{job_name}': {total} units, out={}",
        job_dir.display()
    );
    let state = Arc::new(State {
        job_name: job_name.clone(),
        scheduler: Mutex::new(Scheduler::new(config.job.units, config.max_attempts)),
        out_dir: job_dir,
    });
    if config.exit_when_done {
        listener.set_nonblocking(true)?;
    }
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                let st = state.clone();
                let token = config.token.clone();
                std::thread::spawn(move || {
                    if let Err(e) = handle(stream, &st, &token) {
                        eprintln!("[coord] worker error: {e:#}");
                    }
                });
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                let done = state
                    .scheduler
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_done();
                if done {
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => {
                eprintln!("[coord] accept error: {e}");
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
    eprintln!("[coord] job '{job_name}' complete");
    Ok(())
}

fn handle(stream: TcpStream, state: &Arc<State>, token: &str) -> Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_nodelay(true).ok();
    let mut rd = BufReader::new(stream.try_clone()?);
    let mut wr = stream;
    // Handshake.
    let hello = proto::recv(&mut rd)?;
    let name = hello["name"].as_str().unwrap_or("worker").to_string();
    if !constant_time_eq(hello["token"].as_str().unwrap_or(""), token) {
        let _ = proto::send(&mut wr, &json!({"t":"deny","msg":"bad token"}));
        bail!("worker {name} denied (bad token)");
    }
    proto::send(&mut wr, &json!({"t":"welcome","job":state.job_name}))?;
    eprintln!("[coord] worker '{name}' connected");

    loop {
        let msg = match proto::recv(&mut rd) {
            Ok(v) => v,
            Err(_) => {
                let requeued = state
                    .scheduler
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .requeue_worker(&name);
                if requeued > 0 {
                    eprintln!("[coord] requeued {requeued} unit(s) from vanished worker '{name}'");
                }
                eprintln!("[coord] worker '{name}' disconnected");
                return Ok(());
            }
        };
        match msg["t"].as_str().unwrap_or("") {
            "get" => {
                let (assignment, done) = {
                    let mut sched = state
                        .scheduler
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let assignment = sched.assign(&name);
                    (assignment, sched.is_done())
                };
                match assignment {
                    Some(a) => {
                        eprintln!("[coord] -> '{name}' unit {}", a.id);
                        proto::send(&mut wr, &json!({"t":"unit","id":a.id,"cmd":a.cmd}))?;
                    }
                    None if done => {
                        proto::send(&mut wr, &json!({"t":"stop"}))?;
                        return Ok(());
                    }
                    None => proto::send(&mut wr, &json!({"t":"idle"}))?,
                }
            }
            "out" => {
                let id = msg["id"].as_str().unwrap_or("?");
                let line = msg["line"].as_str().unwrap_or("");
                let path = state.out_dir.join(format!("{}.log", log_name(id)));
                if let Ok(mut f) = File::options().create(true).append(true).open(&path) {
                    let _ = writeln!(f, "{line}");
                }
            }
            "exit" => {
                let id = msg["id"].as_str().unwrap_or("").to_string();
                let code = msg["code"].as_i64().unwrap_or(-1);
                let (counts, done) = {
                    let mut sched = state
                        .scheduler
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    sched.finish(&id, code == 0);
                    (sched.counts(), sched.is_done())
                };
                eprintln!(
                    "[coord] unit {id} exit={code} ({}/{} finished, {} failed)",
                    counts.done + counts.failed,
                    counts.total(),
                    counts.failed
                );
                if done {
                    eprintln!("[coord] job '{}' has no pending units left", state.job_name);
                }
            }
            // "beat" and unknown message types are ignored.
            _ => {}
        }
    }
}

fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn units(ids: &[&str]) -> Vec<UnitSpec> {
        ids.iter()
            .map(|id| UnitSpec {
                id: (*id).to_string(),
                cmd: format!("echo {id}"),
            })
            .collect()
    }

    #[test]
    fn scheduler_assign_finish_and_retry() {
        let mut s = Scheduler::new(units(&["a", "b"]), 2);
        assert_eq!(s.counts().pending, 2);
        let a = s.assign("w1").unwrap();
        assert_eq!(a.id, "a");
        assert_eq!(s.counts().running, 1);
        // Failed first attempt goes back to pending.
        s.finish("a", false);
        assert_eq!(s.counts().pending, 2);
        assert_eq!(s.assign("w1").unwrap().id, "a");
        // Second failure exhausts attempts -> failed.
        s.finish("a", false);
        assert_eq!(s.counts().failed, 1);
        let b = s.assign("w1").unwrap();
        assert_eq!(b.id, "b");
        s.finish("b", true);
        assert_eq!(s.counts().done, 1);
        assert!(s.is_done());
        assert!(s.assign("w2").is_none());
    }

    #[test]
    fn scheduler_requeues_vanished_worker() {
        let mut s = Scheduler::new(units(&["a", "b"]), 1);
        assert_eq!(s.assign("w1").unwrap().id, "a");
        assert_eq!(s.assign("w1").unwrap().id, "b");
        assert_eq!(s.requeue_worker("w1"), 2);
        // With max_attempts = 1 the requeued units are immediately failed.
        assert_eq!(s.counts().failed, 2);
        assert!(s.is_done());

        let mut s = Scheduler::new(units(&["a"]), 2);
        let _ = s.assign("w1").unwrap();
        assert_eq!(s.requeue_worker("w1"), 1);
        assert_eq!(s.counts().pending, 1);
        assert_eq!(s.assign("w2").unwrap().id, "a");
        assert_eq!(s.requeue_worker("someone-else"), 0);
    }

    #[test]
    fn log_names_are_safe() {
        assert_eq!(log_name("u0"), "u0");
        assert_eq!(log_name("../../etc/passwd"), "______etc_passwd");
        assert_eq!(log_name(""), "unit");
    }

    #[test]
    fn constant_time_eq_works() {
        assert!(constant_time_eq("secret", "secret"));
        assert!(!constant_time_eq("secret", "secrex"));
        assert!(!constant_time_eq("secret", "secret2"));
    }
}
