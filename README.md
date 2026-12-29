# workgrid

A tiny, provider-agnostic coordinator/worker job grid in plain synchronous
Rust. A **coordinator** owns a list of shell-command *units*; **workers**
connect over TCP, authenticate with a shared token, pull units, run them, and
stream stdout/stderr lines back to the coordinator, which appends each unit's
output to its own log file.

Nothing here knows about hosting providers or a specific workload — bring any
machines you can reach over TCP.

## Job file

```json
{
  "name": "example",
  "units": [
    {"id": "u0", "cmd": "echo hello"},
    {"id": "u1", "cmd": "sleep 1; echo world"}
  ]
}
```

## CLI

```bash
export WORKGRID_TOKEN=change-me

# coordinator: hands out units, writes <out-dir>/<job>/<unit>.log
workgrid coord --bind 0.0.0.0:8787 --units units.json --out-dir ./runs --exit-when-done

# worker on each machine (repeat --parallel to run slots concurrently)
workgrid worker --coord coordinator-host:8787 --parallel 4
```

`--exit-when-done` makes the coordinator stop accepting once every unit is
done or failed. Without it the coordinator stays up.

## Behaviour

- **Scheduling** — first pending unit first; a unit is marked running when
  handed out.
- **Retries** — a non-zero exit returns the unit to the pending queue until it
  reaches `--max-attempts` (default 5), then marks it failed. Units held by a
  worker that disconnects are re-queued.
- **Output** — every `out` line is appended to `<out-dir>/<job>/<id>.log`;
  unit and job names are sanitized to safe path components.
- **Heartbeat** — workers send a `beat` every 30 seconds.
- **Protocol** — newline-delimited JSON objects over TCP:

  | direction | message |
  |---|---|
  | worker → coordinator | `{"t":"hello","token":"…","name":"host#0"}` |
  | coordinator → worker | `{"t":"welcome","job":"example"}` / `{"t":"deny","msg":"…"}` |
  | worker → coordinator | `{"t":"get"}` |
  | coordinator → worker | `{"t":"unit","id":"u0","cmd":"…"}` / `{"t":"idle"}` / `{"t":"stop"}` |
  | worker → coordinator | `{"t":"out","id":"u0","line":"…"}` |
  | worker → coordinator | `{"t":"exit","id":"u0","code":0}` / `{"t":"beat"}` |

## Security

Plain TCP with a shared token and no encryption. Run it on a private network,
VPN, or SSH tunnel. Unit commands run via `sh -c` as the worker process user —
only feed it job files you trust.

## Library

```rust
use workgrid::coord::{CoordConfig, JobSpec};
use workgrid::worker::WorkerConfig;

// coord::run(CoordConfig { bind, token, job, out_dir, max_attempts, exit_when_done })?;
// worker::run(WorkerConfig { coord, token, parallel, name })?;
```

`coord::Scheduler` is a pure state machine (assign / finish / requeue / counts)
that can be used independently of the network layer.

## Build and test

```bash
cargo test
cargo clippy --all-targets -- -D warnings
```

The tests include unit tests for the scheduler and protocol framing, plus an
end-to-end coordinator + worker run over localhost.

## License

Dual-licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.
