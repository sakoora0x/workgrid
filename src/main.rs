//! `workgrid` command-line interface.

use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use workgrid::coord::{self, CoordConfig, JobSpec};
use workgrid::worker::{self, WorkerConfig};

#[derive(Parser)]
#[command(
    name = "workgrid",
    version,
    about = "Provider-agnostic coordinator/worker job grid"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the coordinator: hand out units and collect per-unit logs
    Coord {
        /// listen address
        #[arg(long, default_value = "127.0.0.1:8787")]
        bind: String,
        /// shared secret workers must present
        #[arg(long, env = "WORKGRID_TOKEN")]
        token: String,
        /// units file: {"name":"job","units":[{"id":"u0","cmd":"..."}]}
        #[arg(long)]
        units: PathBuf,
        /// directory for per-job unit logs
        #[arg(long, default_value = "./workgrid-runs")]
        out_dir: PathBuf,
        /// maximum assignments per unit before it is marked failed
        #[arg(long, default_value_t = 5)]
        max_attempts: u32,
        /// stop once every unit is done or failed
        #[arg(long)]
        exit_when_done: bool,
    },
    /// Run a worker: pull units and execute them
    Worker {
        /// coordinator address (host:port)
        #[arg(long)]
        coord: String,
        /// shared secret presented in the handshake
        #[arg(long, env = "WORKGRID_TOKEN")]
        token: String,
        /// max units to run in parallel on this worker
        #[arg(long, default_value_t = 1)]
        parallel: usize,
        /// worker name (default: $HOSTNAME)
        #[arg(long, default_value = "")]
        name: String,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Coord {
            bind,
            token,
            units,
            out_dir,
            max_attempts,
            exit_when_done,
        } => coord::run(CoordConfig {
            bind,
            token,
            job: JobSpec::load(&units)?,
            out_dir,
            max_attempts,
            exit_when_done,
        }),
        Cmd::Worker {
            coord,
            token,
            parallel,
            name,
        } => worker::run(WorkerConfig {
            coord,
            token,
            parallel,
            name,
        }),
    }
}
