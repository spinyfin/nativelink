// Copyright 2026 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Process-level SIGTERM coverage for hub startup and graceful drain.
//!
//! `sigterm_during_slow_startup_exits_143` fails without the early shutdown
//! listener: a SIGTERM after `NATIVELINK_TEST_STARTUP_READY_FILE` appears,
//! during `NATIVELINK_TEST_STARTUP_PAUSE_MS`, would wait out the pause
//! (or hang) instead of exiting with 143.

#![cfg(unix)]

use std::fs::File;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};
use std::{env, fs, thread};

fn nativelink_bin() -> PathBuf {
    let mut candidates = Vec::new();
    if let Ok(path) = env::var("NATIVELINK_BIN") {
        let cwd = env::current_dir().expect("cwd");
        candidates.push(cwd.join(&path));
        candidates.push(PathBuf::from(&path));
    }
    if let Ok(path) = env::var("CARGO_BIN_EXE_nativelink") {
        candidates.push(PathBuf::from(path));
    }
    candidates.push(env::current_dir().expect("cwd").join("nativelink"));
    candidates
        .into_iter()
        .find(|path| path.is_file())
        .unwrap_or_else(|| panic!("nativelink binary not found"))
}

fn test_tmpdir() -> PathBuf {
    env::var("TEST_TMPDIR").map_or_else(|_| env::temp_dir(), PathBuf::from)
}

fn ephemeral_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("ephemeral bind");
    listener.local_addr().expect("ephemeral addr").port()
}

fn write_config(dir: &Path, port: u16, with_filesystem: bool) -> PathBuf {
    let content_path = dir.join("content");
    let temp_path = dir.join("tmp");
    fs::create_dir_all(&content_path).expect("content dir");
    fs::create_dir_all(&temp_path).expect("temp dir");
    let stores = if with_filesystem {
        format!(
            r#"
            stores: [
                {{
                    name: "FS_STORE",
                    filesystem: {{
                        content_path: "{}",
                        temp_path: "{}",
                    }},
                }},
            ],
            "#,
            content_path.display(),
            temp_path.display()
        )
    } else {
        "stores: [],".to_string()
    };
    let config = format!(
        r#"{{
            {stores}
            servers: [
                {{
                    name: "test_server",
                    listener: {{ http: {{ socket_address: "127.0.0.1:{port}" }} }},
                    services: {{ health: {{}} }},
                }},
            ],
        }}"#
    );
    let path = dir.join("config.json5");
    fs::write(&path, config).expect("write config");
    path
}

struct Hub {
    child: Child,
    log_path: PathBuf,
    ready_path: PathBuf,
}

impl Drop for Hub {
    fn drop(&mut self) {
        drop(self.child.kill());
        drop(self.child.wait());
    }
}

fn spawn_hub(dir: &Path, config: &Path, pause_ms: Option<u64>) -> Hub {
    spawn_hub_with_stall(dir, config, pause_ms, None)
}

fn spawn_hub_with_stall(
    dir: &Path,
    config: &Path,
    pause_ms: Option<u64>,
    stall_after_step: Option<&str>,
) -> Hub {
    let log_path = dir.join("hub.log");
    let ready_path = dir.join("startup-ready");
    let log_file = File::create(&log_path).expect("hub.log");
    let mut command = Command::new(nativelink_bin());
    command
        .arg(config)
        .stdout(Stdio::from(log_file.try_clone().expect("clone hub.log")))
        .stderr(Stdio::from(log_file))
        .env("NATIVELINK_TEST_STARTUP_READY_FILE", &ready_path);
    if let Some(ms) = pause_ms {
        command.env("NATIVELINK_TEST_STARTUP_PAUSE_MS", ms.to_string());
    }
    if let Some(step) = stall_after_step {
        command.env("NATIVELINK_TEST_SHUTDOWN_STALL_AFTER", step);
    }
    let child = command.spawn().expect("spawn nativelink");
    Hub {
        child,
        log_path,
        ready_path,
    }
}

fn snapshot_logs(hub: &Hub) -> String {
    fs::read_to_string(&hub.log_path).unwrap_or_default()
}

fn wait_ready(hub: &Hub, timeout: Duration) {
    let start = Instant::now();
    loop {
        if hub.ready_path.is_file() {
            return;
        }
        let logs = snapshot_logs(hub);
        assert!(
            start.elapsed() < timeout,
            "startup ready file did not appear within {timeout:?}; logs:\n{logs}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn send_sigterm(child: &Child) -> Instant {
    let signal_at = Instant::now();
    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .expect("kill -TERM");
    assert!(status.success(), "kill -TERM failed: {status:?}");
    signal_at
}

struct StallReport {
    marker: String,
    logs: String,
}

fn host_load_average() -> String {
    #[cfg(target_os = "linux")]
    if let Ok(loadavg) = fs::read_to_string("/proc/loadavg") {
        let values = loadavg.split_whitespace().take(3).collect::<Vec<_>>();
        if values.len() == 3 {
            return values.join(",");
        }
    }
    let mut averages = [0_f64; 3];
    // Safety: `getloadavg` writes at most `nelem` doubles to the pointer.
    let count = unsafe { getloadavg(averages.as_mut_ptr(), 3) };
    if count == 3 {
        format!("{:.2},{:.2},{:.2}", averages[0], averages[1], averages[2])
    } else {
        "unavailable".to_string()
    }
}

unsafe extern "C" {
    fn getloadavg(loadavg: *mut f64, nelem: i32) -> i32;
}

fn last_shutdown_step(logs: &str) -> (String, String) {
    logs.lines()
        .filter_map(|line| line.split_once("NATIVELINK_SHUTDOWN_STEP step="))
        .filter_map(|(_, rest)| {
            let mut fields = rest.splitn(2, char::is_whitespace);
            let step = fields.next()?.to_string();
            let details = fields.next().unwrap_or_default().trim().to_string();
            Some((step, details))
        })
        .next_back()
        .unwrap_or_else(|| ("none".to_string(), String::new()))
}

fn stall_report(hub: &Hub, signal_at: Instant) -> StallReport {
    let logs = snapshot_logs(hub);
    let (last_step, last_step_details) = last_shutdown_step(&logs);
    let detail_field = if last_step_details.is_empty() {
        String::new()
    } else {
        format!(" last_shutdown_step_details={last_step_details}")
    };
    let marker = format!(
        "NATIVELINK_STARTUP_SHUTDOWN_STALL elapsed_ms={} load_average={} last_shutdown_step={last_step}{detail_field}",
        signal_at.elapsed().as_millis(),
        host_load_average(),
    );
    let logs = format!("hub log ({}):\n{logs}", hub.log_path.display());
    StallReport { marker, logs }
}

fn wait_exit_result(
    hub: &mut Hub,
    timeout: Duration,
    signal_at: Instant,
) -> Result<ExitStatus, StallReport> {
    let start = Instant::now();
    loop {
        if let Some(status) = hub.child.try_wait().expect("try_wait") {
            return Ok(status);
        }
        if start.elapsed() >= timeout {
            return Err(stall_report(hub, signal_at));
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn print_stall_report(report: &StallReport) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{}\n{}", report.marker, report.logs).expect("write stall report");
    drop(stdout.flush());
}

fn kill_hub(hub: &mut Hub) {
    drop(hub.child.kill());
    drop(hub.child.wait());
}

fn wait_exit(hub: &mut Hub, timeout: Duration, signal_at: Instant) -> ExitStatus {
    match wait_exit_result(hub, timeout, signal_at) {
        Ok(status) => status,
        Err(report) => {
            print_stall_report(&report);
            kill_hub(hub);
            panic!(
                "NATIVELINK_SIGNAL_RACE wait_status=timeout signal=None code=None; nativelink did not exit within {timeout:?}; {}",
                report.marker
            );
        }
    }
}

fn signal_race_line(status: ExitStatus) -> String {
    format!(
        "NATIVELINK_SIGNAL_RACE wait_status={} signal={:?} code={:?}",
        status.into_raw(),
        status.signal(),
        status.code(),
    )
}

fn wait_tcp(addr: &str, timeout: Duration) {
    let start = Instant::now();
    let socket_addr = addr
        .to_socket_addrs()
        .expect("resolve")
        .next()
        .expect("addr");
    loop {
        if TcpStream::connect_timeout(&socket_addr, Duration::from_millis(100)).is_ok() {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "server did not accept on {addr} within {timeout:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn sigterm_during_slow_startup_exits_143() {
    let dir = test_tmpdir().join("sigterm-slow-startup");
    fs::create_dir_all(&dir).expect("tmpdir");
    let port = ephemeral_port();
    let config = write_config(&dir, port, false);
    // 8s is well above the 2s wait; without the early listener this times out.
    let mut hub = spawn_hub(&dir, &config, Some(8_000));
    wait_ready(&hub, Duration::from_secs(10));
    let signal_at = send_sigterm(&hub.child);
    let status = wait_exit(&mut hub, Duration::from_secs(2), signal_at);
    let logs = snapshot_logs(&hub);
    assert_eq!(
        status.code(),
        Some(143),
        "{}; SIGTERM during startup must exit 143; logs:\n{logs}",
        signal_race_line(status)
    );
    assert!(
        !logs.contains("Ready, listening"),
        "startup must not finish after SIGTERM; logs:\n{logs}"
    );
}

#[test]
fn sigterm_after_filesystem_registration_during_startup_exits_143() {
    let dir = test_tmpdir().join("sigterm-registered-filesystem");
    fs::create_dir_all(&dir).expect("tmpdir");
    let config = write_config(&dir, ephemeral_port(), true);
    let mut hub = spawn_hub(&dir, &config, Some(8_000));
    // The marker is emitted after stores and their shutdown hooks register.
    wait_ready(&hub, Duration::from_secs(10));
    let signal_at = send_sigterm(&hub.child);
    let status = wait_exit(&mut hub, Duration::from_secs(2), signal_at);
    assert_eq!(
        status.code(),
        Some(143),
        "{}; SIGTERM after filesystem registration must exit 143; logs:\n{}",
        signal_race_line(status),
        snapshot_logs(&hub)
    );
    assert!(!snapshot_logs(&hub).contains("Ready, listening"));
    assert!(
        !dir.join("tmp/content.index").exists(),
        "startup abort skips persistence"
    );
}

#[test]
fn sigterm_around_ready_exits_143() {
    let dir = test_tmpdir().join("sigterm-around-ready");
    fs::create_dir_all(&dir).expect("tmpdir");
    let port = ephemeral_port();
    let config = write_config(&dir, port, false);
    let mut hub = spawn_hub(&dir, &config, None);
    wait_tcp(&format!("127.0.0.1:{port}"), Duration::from_secs(10));
    let signal_at = send_sigterm(&hub.child);
    let status = wait_exit(&mut hub, Duration::from_secs(5), signal_at);
    let logs = snapshot_logs(&hub);
    assert_eq!(
        status.code(),
        Some(143),
        "{}; SIGTERM around ready must exit 143; logs:\n{logs}",
        signal_race_line(status)
    );
}

#[test]
fn sigterm_on_running_server_takes_graceful_path() {
    let dir = test_tmpdir().join("sigterm-running");
    fs::create_dir_all(&dir).expect("tmpdir");
    let port = ephemeral_port();
    let config = write_config(&dir, port, true);
    let mut hub = spawn_hub(&dir, &config, None);
    wait_tcp(&format!("127.0.0.1:{port}"), Duration::from_secs(10));
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).expect("health connect");
    stream
        .write_all(b"GET /status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .expect("health write");
    let mut body = String::new();
    drop(stream.read_to_string(&mut body));
    assert!(
        body.contains("200") || body.contains("[]"),
        "running server must serve health: {body}"
    );
    let signal_at = send_sigterm(&hub.child);
    let status = wait_exit(&mut hub, Duration::from_secs(5), signal_at);
    let logs = snapshot_logs(&hub);
    assert_eq!(
        status.code(),
        Some(143),
        "{}; SIGTERM on a running server must exit 143; logs:\n{logs}",
        signal_race_line(status)
    );
    assert!(
        logs.contains("Successfully shut down nativelink"),
        "running SIGTERM must take the graceful path; logs:\n{logs}"
    );
    assert!(
        dir.join("tmp/content.index").is_file(),
        "graceful shutdown must persist content.index"
    );
}

#[test]
fn startup_shutdown_stall_reports_last_step_and_hub_log() {
    let dir = test_tmpdir().join("sigterm-stall-diagnostic");
    fs::create_dir_all(&dir).expect("tmpdir");
    let config = write_config(&dir, ephemeral_port(), true);
    let mut hub = spawn_hub_with_stall(
        &dir,
        &config,
        Some(8_000),
        Some("startup_shutdown_received"),
    );
    wait_ready(&hub, Duration::from_secs(10));
    let signal_at = send_sigterm(&hub.child);
    let report = match wait_exit_result(&mut hub, Duration::from_secs(2), signal_at) {
        Ok(status) => {
            kill_hub(&mut hub);
            panic!(
                "stalled hub unexpectedly exited: {status:?}; logs:\n{}",
                snapshot_logs(&hub)
            );
        }
        Err(report) => {
            print_stall_report(&report);
            kill_hub(&mut hub);
            report
        }
    };
    assert!(
        report
            .marker
            .starts_with("NATIVELINK_STARTUP_SHUTDOWN_STALL "),
        "{}",
        report.marker
    );
    assert!(report.marker.contains("elapsed_ms="), "{}", report.marker);
    assert!(report.marker.contains("load_average="), "{}", report.marker);
    assert!(
        report
            .marker
            .contains("last_shutdown_step=startup_shutdown_received"),
        "{}",
        report.marker
    );
    assert!(
        report
            .logs
            .contains("NATIVELINK_SHUTDOWN_STEP step=signal_received"),
        "{}",
        report.logs
    );
    assert!(
        report
            .logs
            .contains("NATIVELINK_SHUTDOWN_STEP step=startup_shutdown_received"),
        "{}",
        report.logs
    );
    assert!(
        !report
            .logs
            .contains("NATIVELINK_SHUTDOWN_STEP step=exiting"),
        "{}",
        report.logs
    );
    kill_hub(&mut hub);
}
