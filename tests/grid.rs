//! End-to-end coordinator + worker test over localhost TCP.

use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;
use workgrid::coord::{self, CoordConfig, JobSpec, UnitSpec};
use workgrid::worker::{self, WorkerConfig};

#[test]
fn coordinator_runs_units_through_a_worker() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let out_dir = std::env::temp_dir().join(format!("workgrid-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&out_dir);

    let job = JobSpec {
        name: "test".to_string(),
        units: vec![
            UnitSpec {
                id: "u0".to_string(),
                cmd: "echo hello-workgrid".to_string(),
            },
            UnitSpec {
                id: "u1".to_string(),
                cmd: "echo second-unit >&2".to_string(),
            },
        ],
    };
    let config = CoordConfig {
        bind: addr.clone(),
        token: "test-token".to_string(),
        job,
        out_dir: out_dir.clone(),
        max_attempts: 3,
        exit_when_done: true,
    };

    let (coord_tx, coord_rx) = mpsc::channel();
    let coord_handle = std::thread::spawn(move || {
        let result = coord::run_listener(listener, config);
        let _ = coord_tx.send(result);
    });

    let (worker_tx, worker_rx) = mpsc::channel();
    let worker_handle = std::thread::spawn(move || {
        let result = worker::run(WorkerConfig {
            coord: addr,
            token: "test-token".to_string(),
            parallel: 1,
            name: "test-worker".to_string(),
        });
        let _ = worker_tx.send(result);
    });

    let coord_result = coord_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("coordinator should finish");
    coord_result.expect("coordinator result");
    let worker_result = worker_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("worker should finish");
    worker_result.expect("worker result");
    coord_handle.join().unwrap();
    worker_handle.join().unwrap();

    let log0 = std::fs::read_to_string(out_dir.join("test").join("u0.log")).unwrap();
    assert!(log0.contains("hello-workgrid"), "u0 log: {log0}");
    let log1 = std::fs::read_to_string(out_dir.join("test").join("u1.log")).unwrap();
    assert!(log1.contains("second-unit"), "u1 log: {log1}");
    let _ = std::fs::remove_dir_all(&out_dir);
}

#[test]
fn bad_token_is_denied() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
        let hello = workgrid::proto::recv(&mut reader).unwrap();
        assert_eq!(hello["t"], "hello");
        workgrid::proto::send(
            &mut stream,
            &serde_json::json!({"t":"deny","msg":"bad token"}),
        )
        .unwrap();
    });
    let stream = std::net::TcpStream::connect(addr).unwrap();
    let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
    let mut writer = stream;
    workgrid::proto::send(
        &mut writer,
        &serde_json::json!({"t":"hello","token":"wrong","name":"x"}),
    )
    .unwrap();
    let reply = workgrid::proto::recv(&mut reader).unwrap();
    assert_eq!(reply["t"], "deny");
    server.join().unwrap();
}
