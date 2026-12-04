#![cfg(feature = "acp-http")]

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

const GUARD: Duration = Duration::from_secs(30);

fn initialize() -> Value {
    json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
        "protocolVersion":1,"clientCapabilities":{}
    }})
}

struct Process {
    child: Child,
    stdout: mpsc::Receiver<String>,
    stderr: mpsc::Receiver<String>,
    diagnostics: Arc<Mutex<String>>,
    readers: Vec<JoinHandle<()>>,
    _root: tempfile::TempDir,
}

impl Process {
    fn spawn(arguments: &[&str], read_stdout: bool, close_stderr_after_notice: bool) -> Self {
        Self::spawn_with_hosts(arguments, read_stdout, close_stderr_after_notice, None)
    }

    fn spawn_with_hosts(
        arguments: &[&str],
        read_stdout: bool,
        close_stderr_after_notice: bool,
        hosts: Option<&std::ffi::OsStr>,
    ) -> Self {
        let root = tempfile::tempdir().unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_goose"));
        command
            .args(["acp", "--no-platform-tools"])
            .args(arguments)
            .env("GOOSE_PATH_ROOT", root.path())
            .env("GOOSE_DISABLE_KEYRING", "1")
            .env_remove("GOOSE_SERVER__SECRET_KEY")
            .env_remove("GOOSE_ACP_HTTP_LISTEN")
            .env_remove("GOOSE_ACP_HTTP_MCP_ALLOWED_HOSTS")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if arguments.contains(&"--http-listen") {
            command.env("GOOSE_SERVER__SECRET_KEY", "process-test-secret");
        }
        if let Some(hosts) = hosts {
            command.env("GOOSE_ACP_HTTP_MCP_ALLOWED_HOSTS", hosts);
        }
        let mut child = command.spawn().unwrap();
        let (out_tx, stdout) = mpsc::channel();
        let (err_tx, stderr) = mpsc::channel();
        let diagnostics = Arc::new(Mutex::new(String::new()));
        let captured = Arc::clone(&diagnostics);
        let errors = child.stderr.take().unwrap();
        let mut readers = vec![thread::spawn(move || {
            let mut errors = BufReader::new(errors);
            loop {
                let mut line = String::new();
                if errors.read_line(&mut line).unwrap() == 0 {
                    return;
                }
                captured.lock().unwrap().push_str(&line);
                let line = line.trim_end().to_owned();
                if close_stderr_after_notice && line.starts_with("ACP HTTP listening at ") {
                    drop(errors);
                    let _ = err_tx.send(line);
                    return;
                }
                let _ = err_tx.send(line);
            }
        })];
        let output = child.stdout.take().unwrap();
        if read_stdout {
            readers.push(thread::spawn(move || {
                for line in BufReader::new(output).lines() {
                    let _ = out_tx.send(line.unwrap());
                }
            }));
        }
        Self {
            child,
            stdout,
            stderr,
            diagnostics,
            readers,
            _root: root,
        }
    }

    fn send(&mut self, request: Value) {
        writeln!(self.child.stdin.as_mut().unwrap(), "{request}").unwrap();
    }

    fn endpoint(&self) -> String {
        loop {
            let line = self.stderr.recv_timeout(GUARD).unwrap_or_else(|error| {
                panic!(
                    "listener not announced: {error}; {}",
                    self.diagnostics.lock().unwrap()
                )
            });
            if let Some(endpoint) = line.strip_prefix("ACP HTTP listening at ") {
                return endpoint.to_owned();
            }
        }
    }

    fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + GUARD;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                for reader in self.readers.drain(..) {
                    reader.join().unwrap();
                }
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "process did not settle; {}",
                self.diagnostics.lock().unwrap()
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn assert_initialize(&self) {
        let line = self.stdout.recv_timeout(GUARD).unwrap_or_else(|error| {
            panic!(
                "no ACP response: {error}; {}",
                self.diagnostics.lock().unwrap()
            )
        });
        let response: Value =
            serde_json::from_str(&line).expect("stdout must contain ACP JSON only");
        assert_eq!(response["id"], 1);
        assert!(response.get("result").is_some(), "{response}");
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
    }
}

#[test]
fn stdio_without_http_preserves_protocol_and_eof() {
    let mut process =
        Process::spawn_with_hosts(&[], true, false, Some(std::ffi::OsStr::new("invalid")));
    process.send(initialize());
    process.assert_initialize();
    drop(process.child.stdin.take());
    assert!(
        process.wait().success(),
        "{}",
        process.diagnostics.lock().unwrap()
    );
    assert!(!process
        .diagnostics
        .lock()
        .unwrap()
        .contains("ACP HTTP listening"));
}

#[test]
fn occupied_listener_refuses_startup_without_consuming_stdin() {
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = occupied.local_addr().unwrap().to_string();
    let mut process = Process::spawn(&["--http-listen", &address], true, false);
    let _ = writeln!(process.child.stdin.as_mut().unwrap(), "{}", initialize());
    assert!(!process.wait().success());
    assert!(process.stdout.try_recv().is_err());
    assert!(!process
        .diagnostics
        .lock()
        .unwrap()
        .contains("ACP HTTP listening"));
    assert!(!process.diagnostics.lock().unwrap().is_empty());
}

#[test]
fn invalid_mcp_hosts_refuse_before_binding_or_consuming_stdin() {
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = occupied.local_addr().unwrap().to_string();
    for hosts in ["invalid", r#"["pod.example:bad"]"#] {
        let mut process = Process::spawn_with_hosts(
            &["--http-listen", &address],
            true,
            false,
            Some(std::ffi::OsStr::new(hosts)),
        );
        let _ = writeln!(process.child.stdin.as_mut().unwrap(), "{}", initialize());
        assert!(!process.wait().success());
        assert!(process.stdout.try_recv().is_err());
        let diagnostics = process.diagnostics.lock().unwrap();
        assert!(
            diagnostics.contains("GOOSE_ACP_HTTP_MCP_ALLOWED_HOSTS"),
            "{diagnostics}"
        );
        assert!(!diagnostics.contains("Cannot bind"), "{diagnostics}");
        assert!(!diagnostics.contains("HTTP listening"), "{diagnostics}");
    }
}

#[test]
fn stdio_eof_exits_with_an_open_http_connection() {
    let mut process = Process::spawn(&["--http-listen", "127.0.0.1:0"], true, false);
    let endpoint = process.endpoint();
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(GUARD)
        .build()
        .unwrap();
    let initialized = client
        .post(&endpoint)
        .header("X-Secret-Key", "process-test-secret")
        .json(&initialize())
        .send()
        .unwrap()
        .error_for_status()
        .unwrap();
    let connection = initialized.headers()["Acp-Connection-Id"].clone();
    let response: Value = initialized.json().unwrap();
    assert_eq!(response["id"], 1);
    let peer = client
        .get(&endpoint)
        .header("X-Secret-Key", "process-test-secret")
        .header("Acp-Connection-Id", connection)
        .header("Accept", "text/event-stream")
        .send()
        .unwrap()
        .error_for_status()
        .unwrap();
    let mcp_endpoint = endpoint.strip_suffix("/acp").unwrap().to_owned() + "/mcp";
    let initialized = client
        .post(&mcp_endpoint)
        .header("X-Secret-Key", "process-test-secret")
        .header("Accept", "application/json, text/event-stream")
        .json(
            &json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
                "protocolVersion":"2025-03-26","capabilities":{},
                "clientInfo":{"name":"process-test","version":"1"}
            }}),
        )
        .send()
        .unwrap()
        .error_for_status()
        .unwrap();
    let mcp_session = initialized.headers()["Mcp-Session-Id"].clone();
    let body = initialized.text().unwrap();
    assert!(
        body.lines()
            .filter_map(|line| { serde_json::from_str::<Value>(line.strip_prefix("data: ")?).ok() })
            .any(|message| message["id"] == 1 && message.get("result").is_some()),
        "{body}"
    );
    client
        .post(&mcp_endpoint)
        .header("X-Secret-Key", "process-test-secret")
        .header("Accept", "application/json, text/event-stream")
        .header("Mcp-Session-Id", mcp_session.clone())
        .header("MCP-Protocol-Version", "2025-03-26")
        .json(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap();
    let mcp_peer = client
        .get(&mcp_endpoint)
        .header("X-Secret-Key", "process-test-secret")
        .header("Mcp-Session-Id", mcp_session)
        .header("MCP-Protocol-Version", "2025-03-26")
        .header("Accept", "text/event-stream")
        .send()
        .unwrap()
        .error_for_status()
        .unwrap();
    process.send(initialize());
    process.assert_initialize();
    drop(process.child.stdin.take());
    assert!(
        process.wait().success(),
        "{}",
        process.diagnostics.lock().unwrap()
    );
    drop(peer);
    drop(mcp_peer);
}

#[test]
fn broken_stdout_exits_while_stdin_remains_open() {
    for close_stderr in [false, true] {
        let mut process = Process::spawn(&["--http-listen", "127.0.0.1:0"], false, close_stderr);
        process.endpoint();
        process.send(initialize());
        assert_eq!(process.wait().code(), Some(1));
        if !close_stderr {
            assert!(process.diagnostics.lock().unwrap().contains("Error:"));
        }
    }
}
