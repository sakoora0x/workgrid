//! Worker: connect to the coordinator, pull units, execute them, stream output.
//!
//! Each parallel slot uses its own connection (no multiplexing). A heartbeat
//! thread sends `{"t":"beat"}` every 30 seconds while the slot is connected.

use crate::proto;
use anyhow::{anyhow, bail, Context, Result};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader};
use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Worker configuration.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Coordinator address (`host:port`).
    pub coord: String,
    /// Shared secret presented in the handshake.
    pub token: String,
    /// Number of concurrent slots (connections) to open (at least 1).
    pub parallel: usize,
    /// Worker name; empty uses `$HOSTNAME` (or `worker`), slots append `#N`.
    pub name: String,
}

/// Run a worker with `config.parallel` slots until the coordinator sends
/// `stop` (or the process is terminated).
///
/// Reconnects automatically when a slot loses its connection.
///
/// # Errors
///
/// This function only returns when every slot has received `stop`.
pub fn run(config: WorkerConfig) -> Result<()> {
    let host = if config.name.is_empty() {
        std::env::var("HOSTNAME").unwrap_or_else(|_| "worker".to_string())
    } else {
        config.name.clone()
    };
    let n = config.parallel.max(1);
    eprintln!("[worker] {n} slot(s) -> {}", config.coord);
    let mut handles = Vec::new();
    for slot in 0..n {
        let coord = config.coord.clone();
        let token = config.token.clone();
        let host = host.clone();
        handles.push(std::thread::spawn(move || loop {
            let name = format!("{host}#{slot}");
            if let Err(e) = slot_loop(&coord, &token, &name) {
                eprintln!("[worker] slot {slot} error: {e:#}; reconnecting in 5s");
                std::thread::sleep(Duration::from_secs(5));
            } else {
                return;
            }
        }));
    }
    for h in handles {
        let _ = h.join();
    }
    Ok(())
}

fn slot_loop(coord: &str, token: &str, name: &str) -> Result<()> {
    let stream = TcpStream::connect(coord).with_context(|| format!("connect {coord}"))?;
    stream.set_nodelay(true).ok();
    let mut rd = BufReader::new(stream.try_clone()?);
    let mut wr = stream;
    proto::send(&mut wr, &json!({"t":"hello","token":token,"name":name}))?;
    match proto::recv(&mut rd)?["t"].as_str() {
        Some("welcome") => {}
        Some("deny") => bail!("coordinator denied registration (bad token)"),
        _ => bail!("coordinator denied registration"),
    }
    let writer = Arc::new(Mutex::new(wr));
    let stop = Arc::new(AtomicBool::new(false));
    let hb_stop = stop.clone();
    let hb_writer = writer.clone();
    let heartbeat = std::thread::spawn(move || {
        while !hb_stop.load(Ordering::Relaxed) {
            // Sleep in one-second steps so shutdown is prompt.
            for _ in 0..30 {
                if hb_stop.load(Ordering::Relaxed) {
                    return;
                }
                std::thread::sleep(Duration::from_secs(1));
            }
            if send(&hb_writer, &json!({"t":"beat"})).is_err() {
                return;
            }
        }
    });
    let outcome = run_units(&mut rd, &writer, name);
    stop.store(true, Ordering::Relaxed);
    let _ = heartbeat.join();
    outcome
}

fn send(writer: &Arc<Mutex<TcpStream>>, value: &Value) -> Result<()> {
    let mut stream = writer.lock().map_err(|_| anyhow!("writer lock poisoned"))?;
    proto::send(&mut stream, value)
}

fn run_units(
    rd: &mut BufReader<TcpStream>,
    writer: &Arc<Mutex<TcpStream>>,
    name: &str,
) -> Result<()> {
    loop {
        send(writer, &json!({"t":"get"}))?;
        let msg = proto::recv(rd)?;
        match msg["t"].as_str().unwrap_or("") {
            "unit" => {
                let id = msg["id"].as_str().unwrap_or("?").to_string();
                let cmd = msg["cmd"].as_str().unwrap_or("").to_string();
                eprintln!("[worker] {name} running unit {id}: {cmd}");
                send(writer, &json!({"t":"start","id":id}))?;
                let mut child = Command::new("sh")
                    .arg("-c")
                    .arg(&cmd)
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .with_context(|| format!("spawn unit {id}"))?;
                let out = child.stdout.take().context("child stdout")?;
                let err = child.stderr.take().context("child stderr")?;
                let t1 = stream_lines(out, writer.clone(), id.clone());
                let t2 = stream_lines(err, writer.clone(), id.clone());
                let status = child.wait()?;
                let _ = t1.join();
                let _ = t2.join();
                send(
                    writer,
                    &json!({"t":"exit","id":id,"code":status.code().unwrap_or(-1)}),
                )?;
            }
            "stop" => return Ok(()),
            "idle" => std::thread::sleep(Duration::from_secs(5)),
            _ => std::thread::sleep(Duration::from_secs(2)),
        }
    }
}

fn stream_lines<R: std::io::Read + Send + 'static>(
    r: R,
    writer: Arc<Mutex<TcpStream>>,
    id: String,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        for line in BufReader::new(r).lines().map_while(Result::ok) {
            if send(&writer, &json!({"t":"out","id":id,"line":line})).is_err() {
                break;
            }
        }
    })
}
