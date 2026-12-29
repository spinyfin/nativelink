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

//! The `required_volume` startup check. Where a test needs a volume to count
//! as mounted, `StandInVolume` answers the mount lookup for a plain directory;
//! the rest use the running system's mount table. The binary is exercised
//! against real mounted volumes in `//:nativelink_required_volume_test`.

use core::time::Duration;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc;

use nativelink_config::cas_server::RequiredVolumeConfig;
use nativelink_macro::nativelink_test;
use nativelink_util::required_volume::{
    MountLookup, SystemMounts, VolumeRefusal, check_required_volume,
};
use pretty_assertions::assert_eq;
use tempfile::TempDir;

const DEADLINE: Duration = Duration::from_secs(30);

struct StandInVolume(PathBuf);

impl MountLookup for StandInVolume {
    fn require_separate_volume(&self, directory: &Path) -> Result<(), String> {
        if directory == self.0 {
            Ok(())
        } else {
            Err(format!("'{}' is not a mount point", directory.display()))
        }
    }
}

/// Blocks like a file operation on a stalled drive, until the sender is dropped.
struct StalledVolume(mpsc::Receiver<()>);

impl MountLookup for StalledVolume {
    fn require_separate_volume(&self, _directory: &Path) -> Result<(), String> {
        self.0.recv().unwrap_err();
        Ok(())
    }
}

fn config(mount_point: &Path, data_path: Option<&Path>) -> RequiredVolumeConfig {
    RequiredVolumeConfig {
        mount_point: mount_point.to_str().unwrap().to_string(),
        data_path: data_path.map(|path| path.to_str().unwrap().to_string()),
    }
}

/// A scratch directory and a `volume` directory inside it, with the temporary
/// directory's own symlinks resolved.
fn scratch() -> (TempDir, PathBuf) {
    let scratch = TempDir::new().unwrap();
    let volume = scratch.path().canonicalize().unwrap().join("volume");
    fs::create_dir(&volume).unwrap();
    (scratch, volume)
}

fn entries(directory: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

async fn check(
    mount_point: &Path,
    data_path: Option<&Path>,
    mounts: impl MountLookup,
) -> Result<(), VolumeRefusal> {
    check_required_volume(&config(mount_point, data_path), mounts, DEADLINE).await
}

fn assert_refused(result: Result<(), VolumeRefusal>, path: &Path, reason: &str) {
    let refusal = result.expect_err("the check must refuse");
    assert_eq!(refusal.path, path);
    assert!(
        refusal.reason.contains(reason),
        "expected '{reason}' in '{refusal}'"
    );
}

#[nativelink_test]
async fn healthy_volume_is_accepted_and_the_probe_is_removed() {
    let (_scratch, volume) = scratch();
    let data = volume.join("nativelink/v1");
    fs::create_dir_all(&data).unwrap();

    check(&volume, None, StandInVolume(volume.clone()))
        .await
        .unwrap();
    check(&volume, Some(&data), StandInVolume(volume.clone()))
        .await
        .unwrap();

    assert_eq!(entries(&volume), ["nativelink"]);
    assert_eq!(entries(&data), Vec::<String>::new());
}

#[cfg(unix)]
#[nativelink_test]
async fn unwritable_volume_is_refused_although_its_directories_exist() {
    use std::os::unix::fs::PermissionsExt;

    let (_scratch, volume) = scratch();
    fs::create_dir(volume.join("content")).unwrap();
    fs::set_permissions(&volume, fs::Permissions::from_mode(0o555)).unwrap();

    let result = check(&volume, None, StandInVolume(volume.clone())).await;
    fs::set_permissions(&volume, fs::Permissions::from_mode(0o755)).unwrap();

    assert_refused(result, &volume, "cannot create probe file");
    assert_eq!(entries(&volume), ["content"]);
}

#[nativelink_test]
async fn missing_paths_are_refused_and_not_created() {
    let (_scratch, volume) = scratch();
    let absent = volume.with_file_name("absent");
    assert_refused(
        check(&absent, None, StandInVolume(absent.clone())).await,
        &absent,
        "does not exist",
    );
    assert!(!absent.exists());

    let data = volume.join("nativelink/v1");
    assert_refused(
        check(&volume, Some(&data), StandInVolume(volume.clone())).await,
        &data,
        "does not exist",
    );
    assert_eq!(entries(&volume), Vec::<String>::new());
}

#[nativelink_test]
async fn a_file_in_place_of_the_mount_point_is_refused() {
    let (_scratch, volume) = scratch();
    let file = volume.join("file");
    fs::write(&file, b"").unwrap();
    assert_refused(
        check(&file, None, StandInVolume(file.clone())).await,
        &file,
        "is not a directory",
    );
}

#[nativelink_test]
async fn a_writable_plain_directory_is_not_a_mounted_volume() {
    let (_scratch, volume) = scratch();
    assert_refused(
        check(&volume, None, SystemMounts).await,
        &volume,
        "is not a mount point",
    );
    assert_eq!(entries(&volume), Vec::<String>::new());
}

#[nativelink_test]
async fn the_root_filesystem_is_refused() {
    let root = Path::new(if cfg!(windows) { "C:\\" } else { "/" });
    let reason = if cfg!(target_os = "macos") {
        "on the internal disk"
    } else if cfg!(unix) {
        "is the internal disk"
    } else {
        "not supported"
    };
    assert_refused(check(root, None, SystemMounts).await, root, reason);
}

/// A real mount point with its own device number that is still the internal disk.
#[cfg(target_os = "macos")]
#[nativelink_test]
async fn an_internal_apfs_volume_is_refused() {
    let data_volume = Path::new("/System/Volumes/Data");
    assert_refused(
        check(data_volume, None, SystemMounts).await,
        data_volume,
        "on the internal disk",
    );
}

#[cfg(unix)]
#[nativelink_test]
async fn symlinks_are_refused() {
    use std::os::unix::fs::symlink;

    let (_scratch, volume) = scratch();
    let real = volume.with_file_name("real");
    fs::create_dir_all(real.join("data")).unwrap();

    // In place of the mount point, with and without a trailing slash.
    let link = volume.with_file_name("link");
    symlink(&real, &link).unwrap();
    for spelled in [link.clone(), PathBuf::from(format!("{}/", link.display()))] {
        let result = check(&spelled, None, StandInVolume(link.clone())).await;
        let refusal = result.expect_err("a symlinked mount point must be refused");
        assert!(refusal.reason.contains("is a symlink"), "{refusal}");
    }

    // Below the mount point.
    let data = volume.join("data");
    symlink(real.join("data"), &data).unwrap();
    assert_refused(
        check(&volume, Some(&data), StandInVolume(volume.clone())).await,
        &data,
        "is a symlink",
    );
    assert_eq!(entries(&real.join("data")), Vec::<String>::new());
}

#[nativelink_test]
async fn data_paths_that_can_leave_the_volume_are_refused() {
    let (_scratch, volume) = scratch();
    let elsewhere = volume.with_file_name("volume-other");
    fs::create_dir(&elsewhere).unwrap();
    for (data, reason) in [
        (elsewhere.clone(), "not inside mount_point"),
        (volume.join("..").join("volume-other"), "without '..'"),
        (PathBuf::from("relative"), "must be an absolute path"),
    ] {
        assert_refused(
            check(&volume, Some(&data), StandInVolume(volume.clone())).await,
            &data,
            reason,
        );
    }
    assert_eq!(entries(&elsewhere), Vec::<String>::new());
}

#[nativelink_test]
async fn a_stalled_volume_is_refused_at_the_deadline() {
    let (_scratch, volume) = scratch();
    let (release, stalled) = mpsc::channel();

    let result = check_required_volume(
        &config(&volume, None),
        StalledVolume(stalled),
        Duration::from_millis(100),
    )
    .await;
    // Let the blocked thread finish so the test runtime can shut down.
    drop(release);

    assert_refused(result, &volume, "did not finish within 100ms");
}
