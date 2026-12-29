//! Newline-delimited JSON framing over TCP.

use anyhow::{bail, Result};
use serde_json::Value;
use std::io::{BufRead, Write};
use std::net::TcpStream;

/// Write one JSON value as a single newline-terminated line and flush.
///
/// # Errors
///
/// Returns I/O or serialization errors.
pub fn send(stream: &mut TcpStream, value: &Value) -> Result<()> {
    stream.write_all(value.to_string().as_bytes())?;
    stream.write_all(b"\n")?;
    stream.flush()?;
    Ok(())
}

/// Read one JSON value from a buffered reader.
///
/// # Errors
///
/// Returns an error on EOF (`connection closed`), I/O errors, or invalid JSON.
pub fn recv(reader: &mut impl BufRead) -> Result<Value> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        bail!("connection closed");
    }
    Ok(serde_json::from_str(line.trim())?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::BufReader;
    use std::net::TcpListener;

    #[test]
    fn roundtrip_over_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut writer = stream.try_clone().unwrap();
            let mut reader = BufReader::new(stream);
            let msg = recv(&mut reader).unwrap();
            assert_eq!(msg["t"], "hello");
            send(&mut writer, &json!({"t": "welcome", "job": "test"})).unwrap();
        });
        let mut stream = TcpStream::connect(addr).unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        send(&mut stream, &json!({"t": "hello"})).unwrap();
        let reply = recv(&mut reader).unwrap();
        assert_eq!(reply["t"], "welcome");
        server.join().unwrap();
    }

    #[test]
    fn recv_reports_closed_connection() {
        let mut reader = BufReader::new(&b""[..]);
        assert!(recv(&mut reader).is_err());
    }
}
