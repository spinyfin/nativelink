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

//! `required_volume` through the real binary and the real mount table.
//!
//! The test listens in place of the scheduler, so a connection is a worker
//! trying to register. The cases that need a mounted volume attach a small
//! disk image with `hdiutil` and run on macOS only.

#![cfg(unix)]

mod process_support;

use std::fs::{self, File};
use std::io::ErrorKind;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use process_support::{nativelink_bin, test_tmpdir};

const TIMEOUT: Duration = Duration::from_secs(30);

/// A scratch directory per test, with symlinks in the temporary root resolved.
fn scratch(name: &str) -> PathBuf {
    let dir = test_tmpdir().join(name);
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("scratch dir");
    dir.canonicalize().expect("canonical scratch dir")
}

/// A worker whose store and work directories are all below `data`.
struct Worker {
    scheduler: TcpListener,
    config: PathBuf,
    log: PathBuf,
}

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        drop(self.0.kill());
        drop(self.0.wait());
    }
}

impl Worker {
    fn new(dir: &Path, data: &Path, mount_point: Option<&Path>) -> Self {
        let scheduler = TcpListener::bind("127.0.0.1:0").expect("scheduler bind");
        scheduler.set_nonblocking(true).expect("nonblocking");
        let port = scheduler.local_addr().expect("scheduler addr").port();
        let required_volume = mount_point.map_or_else(String::new, |mount_point| {
            format!(
                r#"required_volume: {{ mount_point: "{}", data_path: "{}" }},"#,
                mount_point.display(),
                data.display()
            )
        });
        let data = data.display();
        let config = dir.join("config.json5");
        fs::write(
            &config,
            format!(
                r#"{{
                    {required_volume}
                    stores: [
                        {{ name: "AC", memory: {{}} }},
                        {{ name: "FILES", filesystem: {{
                            content_path: "{data}/content", temp_path: "{data}/tmp" }} }},
                        {{ name: "CAS", fast_slow: {{
                            fast: {{ ref_store: {{ name: "FILES" }} }},
                            slow: {{ memory: {{}} }} }} }},
                    ],
                    workers: [{{ local: {{
                        worker_api_endpoint: {{ uri: "grpc://127.0.0.1:{port}" }},
                        cas_fast_slow_store: "CAS",
                        upload_action_result: {{ ac_store: "AC" }},
                        work_directory: "{data}/work",
                        platform_properties: {{}},
                    }} }}],
                    servers: [],
                }}"#
            ),
        )
        .expect("write config");
        Self {
            scheduler,
            config,
            log: dir.join("worker.log"),
        }
    }

    fn spawn(&self) -> Process {
        let log = File::create(&self.log).expect("worker.log");
        Process(
            Command::new(nativelink_bin())
                .arg(&self.config)
                .stdout(Stdio::from(log.try_clone().expect("clone worker.log")))
                .stderr(Stdio::from(log))
                .spawn()
                .expect("spawn nativelink"),
        )
    }

    fn logs(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn connected(&self) -> bool {
        match self.scheduler.accept() {
            Ok(_connection) => true,
            Err(err) if err.kind() == ErrorKind::WouldBlock => false,
            Err(err) => panic!("scheduler accept: {err}"),
        }
    }

    /// Runs the worker until it tries to register, then stops it.
    fn assert_registers(&self) {
        let mut process = self.spawn();
        let started = Instant::now();
        while !self.connected() {
            let exited: Option<ExitStatus> = process.0.try_wait().expect("try_wait");
            assert!(
                exited.is_none() && started.elapsed() < TIMEOUT,
                "worker did not try to register ({exited:?}); logs:\n{}",
                self.logs()
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// The worker must exit 1, name `data` and `reason`, and never connect.
    fn assert_refuses(&self, data: &Path, reason: &str) {
        let mut process = self.spawn();
        let started = Instant::now();
        let status = loop {
            if let Some(status) = process.0.try_wait().expect("try_wait") {
                break status;
            }
            assert!(
                started.elapsed() < TIMEOUT,
                "worker did not exit; logs:\n{}",
                self.logs()
            );
            thread::sleep(Duration::from_millis(20));
        };
        let logs = self.logs();
        assert_eq!(status.code(), Some(1), "logs:\n{logs}");
        let refusals: Vec<&str> = logs
            .lines()
            .filter(|line| line.contains("Refusing to start"))
            .collect();
        assert_eq!(refusals.len(), 1, "logs:\n{logs}");
        for expected in [&format!("'{}'", data.display()), reason] {
            assert!(
                refusals[0].contains(expected),
                "expected '{expected}'; logs:\n{logs}"
            );
        }
        assert!(!self.connected(), "registration attempted; logs:\n{logs}");
    }
}

fn assert_no_worker_directories(data: &Path) {
    for name in ["content", "content.exec", "tmp", "work"] {
        let path = data.join(name);
        assert!(!path.exists(), "{} was created", path.display());
    }
}

fn assert_no_probe_left(data: &Path) {
    for entry in fs::read_dir(data).expect("read data dir") {
        let name = entry.expect("entry").file_name();
        assert!(
            !name.to_string_lossy().contains("volume-probe"),
            "probe file left behind: {}",
            name.display()
        );
    }
}

#[test]
fn without_the_setting_a_plain_directory_is_used_as_before() {
    let dir = scratch("no-setting");
    let data = dir.join("volume/data");
    let worker = Worker::new(&dir, &data, None);
    worker.assert_registers();
    for name in ["content", "tmp", "work"] {
        assert!(data.join(name).is_dir(), "{name} was not created");
    }
}

#[test]
fn a_writable_plain_directory_in_place_of_the_volume_is_refused() {
    let dir = scratch("plain-directory");
    let mount_point = dir.join("volume");
    let data = mount_point.join("data");
    fs::create_dir_all(&data).expect("leftover directory");
    let worker = Worker::new(&dir, &data, Some(&mount_point));
    worker.assert_refuses(&data, "is not a mount point");
    assert_no_worker_directories(&data);
    assert_no_probe_left(&data);
}

#[test]
fn a_missing_volume_is_refused_and_not_created() {
    let dir = scratch("missing");
    let mount_point = dir.join("volume");
    let data = mount_point.join("data");
    let worker = Worker::new(&dir, &data, Some(&mount_point));
    worker.assert_refuses(&data, "does not exist");
    assert!(!mount_point.exists(), "the mount point was created");
}

#[test]
fn a_symlink_in_place_of_the_volume_is_refused() {
    let dir = scratch("symlink");
    let target = dir.join("internal");
    fs::create_dir_all(target.join("data")).expect("target");
    let mount_point = dir.join("volume");
    std::os::unix::fs::symlink(&target, &mount_point).expect("symlink");
    let data = mount_point.join("data");
    let worker = Worker::new(&dir, &data, Some(&mount_point));
    worker.assert_refuses(&data, "is a symlink");
    assert_no_worker_directories(&target.join("data"));
}

#[cfg(target_os = "macos")]
mod mounted_volume {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    struct DiskImage {
        image: PathBuf,
        mount_point: PathBuf,
    }

    fn hdiutil(args: &[&str], paths: &[&Path]) {
        let output = Command::new("/usr/bin/hdiutil")
            .args(args)
            .args(paths)
            .output()
            .expect("run hdiutil");
        assert!(
            output.status.success(),
            "hdiutil {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    impl DiskImage {
        fn create(dir: &Path) -> Self {
            let image = dir.join("volume.dmg");
            hdiutil(
                &[
                    "create", "-size", "16m", "-fs", "APFS", "-volname", "nltest",
                ],
                &[&image],
            );
            Self {
                image,
                mount_point: dir.join("volume"),
            }
        }

        fn attach(&self, mode: &str) {
            hdiutil(
                &["attach", "-nobrowse", mode, "-mountpoint"],
                &[&self.mount_point, &self.image],
            );
        }

        fn detach(&self) {
            hdiutil(&["detach", "-force"], &[&self.mount_point]);
        }
    }

    impl Drop for DiskImage {
        fn drop(&mut self) {
            // Already detached is fine, and a panic here would hide the failure.
            drop(
                Command::new("/usr/bin/hdiutil")
                    .args(["detach", "-force"])
                    .arg(&self.mount_point)
                    .output(),
            );
        }
    }

    #[test]
    fn a_volume_that_mounts_late_is_accepted_on_a_later_start() {
        let dir = scratch("late-mount");
        let volume = DiskImage::create(&dir);
        let data = volume.mount_point.join("data");
        volume.attach("-readwrite");
        fs::create_dir(&data).expect("data dir on the volume");
        volume.detach();

        let worker = Worker::new(&dir, &data, Some(&volume.mount_point));
        worker.assert_refuses(&data, "does not exist");
        assert!(!data.exists());

        volume.attach("-readwrite");
        worker.assert_registers();
        assert!(data.join("content").is_dir());
        assert!(data.join("work").is_dir());
        assert_no_probe_left(&data);
    }

    #[test]
    fn a_read_only_volume_is_refused_although_its_directories_exist() {
        let dir = scratch("read-only");
        let volume = DiskImage::create(&dir);
        let data = volume.mount_point.join("data");
        volume.attach("-readwrite");
        for name in ["content", "tmp", "work"] {
            fs::create_dir_all(data.join(name)).expect("leftover directory");
        }
        fs::write(data.join("work/leftover"), b"kept").expect("leftover file");
        volume.detach();
        volume.attach("-readonly");

        let worker = Worker::new(&dir, &data, Some(&volume.mount_point));
        worker.assert_refuses(&data, "cannot create probe file");
        assert_eq!(
            fs::read_dir(data.join("content")).expect("content").count(),
            0
        );
        assert!(data.join("work/leftover").is_file(), "work was cleared");
    }

    #[test]
    fn an_unwritable_data_path_on_a_mounted_volume_is_refused() {
        let dir = scratch("unwritable");
        let volume = DiskImage::create(&dir);
        let data = volume.mount_point.join("data");
        volume.attach("-readwrite");
        fs::create_dir(&data).expect("data dir on the volume");
        fs::set_permissions(&data, fs::Permissions::from_mode(0o555)).expect("chmod");

        let worker = Worker::new(&dir, &data, Some(&volume.mount_point));
        worker.assert_refuses(&data, "cannot create probe file");
        assert_no_worker_directories(&data);
    }
}
