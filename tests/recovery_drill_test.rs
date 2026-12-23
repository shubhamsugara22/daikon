//! SIGKILL drill: writes acknowledged before a hard kill must be present after WAL replay.

use reqwest::blocking::Client;
use reqwest::StatusCode;
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const KEY_COUNT: usize = 200;

struct Server {
    child: Child,
    base: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        // Kills with SIGKILL on Unix and TerminateProcess on Windows.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

fn start_server(data_dir: &Path, port: u16) -> Server {
    let child = Command::new(env!("CARGO_BIN_EXE_server"))
        .env("KV_BIND", format!("127.0.0.1:{port}"))
        .env("KV_STORE_PATH", data_dir.join("store.json"))
        .env("KV_WAL_PATH", data_dir.join("server.wal"))
        .env("KV_SNAPSHOTS_DIR", data_dir.join("snapshots"))
        .env("KV_RATE_LIMIT_ENABLED", "false")
        .env_remove("KV_API_KEY")
        .env_remove("KV_TLS_CERT")
        .env_remove("KV_TLS_KEY")
        .env_remove("KV_NODE_ROLE")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn server binary");
    Server {
        child,
        base: format!("http://127.0.0.1:{port}"),
    }
}

fn wait_ready(client: &Client, base: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ready = client
            .get(format!("{base}/api/health/ready"))
            .send()
            .map(|response| response.status().is_success())
            .unwrap_or(false);
        if ready {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "server did not become ready within 30s"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn sigkill_after_acknowledged_writes_recovers_every_key() {
    let dir = tempfile::tempdir().expect("temp dir");
    let port = free_port();
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("http client");

    let server = start_server(dir.path(), port);
    wait_ready(&client, &server.base);

    let expected: Vec<(String, String)> = (0..KEY_COUNT)
        .map(|i| {
            (
                format!("drill:{i}"),
                format!("value-{i}-{}", "y".repeat(i * 7)),
            )
        })
        .collect();
    for (key, value) in &expected {
        let response = client
            .put(format!("{}/api/keys/{key}", server.base))
            .json(&serde_json::json!({ "value": value }))
            .send()
            .expect("PUT request");
        assert!(
            response.status().is_success(),
            "PUT {key} returned {}",
            response.status()
        );
    }

    // Drop kills the process without graceful shutdown or snapshot.
    drop(server);

    let server = start_server(dir.path(), port);
    wait_ready(&client, &server.base);
    for (key, value) in &expected {
        let response = client
            .get(format!("{}/api/keys/{key}", server.base))
            .send()
            .expect("GET request");
        assert_eq!(response.status(), StatusCode::OK, "GET {key} after restart");
        let restored: String = response.json().expect("JSON string body");
        assert_eq!(&restored, value, "value mismatch for {key}");
    }
}
