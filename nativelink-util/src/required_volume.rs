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

//! The startup check behind the `required_volume` config setting.
//!
//! Creating a store or work directory below a mount point whose volume is
//! missing silently puts the data on the internal disk, and `create_dir_all`
//! succeeds on an existing directory that cannot be written. This check runs
//! before either can happen, and creates nothing but a probe file that it
//! deletes again, on a volume it has already identified.

use core::fmt;
use core::time::Duration;
use std::fs::{Metadata, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use nativelink_config::cas_server::RequiredVolumeConfig;

use crate::spawn_blocking;

/// How long the check may take before the volume is considered stalled.
pub const REQUIRED_VOLUME_CHECK_DEADLINE: Duration = Duration::from_secs(60);

/// Why the process must not start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeRefusal {
    /// The configured data path.
    pub path: PathBuf,
    pub reason: String,
}

impl fmt::Display for VolumeRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "required volume check failed for '{}': {}",
            self.path.display(),
            self.reason
        )
    }
}

impl core::error::Error for VolumeRefusal {}

/// Answers whether a directory is the root of a volume that is not the internal
/// disk. A trait so tests can stand a plain directory in for a mounted volume.
pub trait MountLookup: Send + 'static {
    /// # Errors
    ///
    /// Returns the reason `directory` is not such a mount point.
    fn require_separate_volume(&self, directory: &Path) -> Result<(), String>;
}

/// The mount table of the running system.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemMounts;

#[cfg(target_os = "macos")]
mod system {
    use core::ffi::c_char;
    use core::mem::MaybeUninit;
    use std::ffi::{CString, OsStr};
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    fn statfs(path: &Path) -> Result<libc::statfs, String> {
        let c_path = CString::new(path.as_os_str().as_bytes())
            .map_err(|err| format!("'{}' is not a valid path: {err}", path.display()))?;
        let mut stats = MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: `c_path` is NUL terminated and `stats` is a writable `statfs`.
        let result = unsafe { libc::statfs(c_path.as_ptr(), stats.as_mut_ptr()) };
        if result != 0 {
            return Err(format!(
                "cannot read the mount table for '{}': {}",
                path.display(),
                std::io::Error::last_os_error()
            ));
        }
        // SAFETY: `statfs` returned success, so it filled `stats`.
        Ok(unsafe { stats.assume_init() })
    }

    fn field(chars: &[c_char]) -> &OsStr {
        let bytes: &[u8] =
            // SAFETY: `c_char` and `u8` have the same size and alignment.
            unsafe { core::slice::from_raw_parts(chars.as_ptr().cast(), chars.len()) };
        let end = bytes.iter().position(|&byte| byte == 0);
        OsStr::from_bytes(&bytes[..end.unwrap_or(bytes.len())])
    }

    /// The disk number of `/dev/diskNsM`. APFS volumes that share a container,
    /// and so share the physical disk, share this number. `None` for sources
    /// that are not local disks, such as network shares.
    fn disk_number(source: &OsStr) -> Option<&str> {
        let rest = source.to_str()?.strip_prefix("/dev/disk")?;
        let end = rest.find(|c: char| !c.is_ascii_digit());
        Some(&rest[..end.unwrap_or(rest.len())])
    }

    pub(super) fn require_separate_volume(directory: &Path) -> Result<(), String> {
        let canonical = directory
            .canonicalize()
            .map_err(|err| format!("cannot resolve '{}': {err}", directory.display()))?;
        let volume = statfs(&canonical)?;
        let mounted_on = field(&volume.f_mntonname);
        if mounted_on != canonical.as_os_str() {
            return Err(format!(
                "'{}' is not a mount point; it is a directory on the volume mounted at '{}'",
                directory.display(),
                Path::new(mounted_on).display()
            ));
        }
        let root = statfs(Path::new("/"))?;
        let disk = disk_number(field(&volume.f_mntfromname));
        if disk.is_some() && disk == disk_number(field(&root.f_mntfromname)) {
            return Err(format!(
                "'{}' is on the internal disk that holds '/'",
                directory.display()
            ));
        }
        Ok(())
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
mod system {
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;

    fn device(path: &Path) -> Result<u64, String> {
        path.metadata()
            .map(|metadata| metadata.dev())
            .map_err(|err| format!("cannot inspect '{}': {err}", path.display()))
    }

    pub(super) fn require_separate_volume(directory: &Path) -> Result<(), String> {
        let canonical = directory
            .canonicalize()
            .map_err(|err| format!("cannot resolve '{}': {err}", directory.display()))?;
        let volume = device(&canonical)?;
        let Some(parent) = canonical.parent() else {
            return Err("'/' is the internal disk".to_string());
        };
        if device(parent)? == volume {
            return Err(format!(
                "'{}' is not a mount point; it is a directory on the same volume as its parent",
                directory.display()
            ));
        }
        if device(Path::new("/"))? == volume {
            return Err(format!(
                "'{}' is on the internal disk that holds '/'",
                directory.display()
            ));
        }
        Ok(())
    }
}

#[cfg(not(unix))]
mod system {
    use std::path::Path;

    pub(super) fn require_separate_volume(_directory: &Path) -> Result<(), String> {
        Err("required_volume is not supported on this platform".to_string())
    }
}

impl MountLookup for SystemMounts {
    fn require_separate_volume(&self, directory: &Path) -> Result<(), String> {
        system::require_separate_volume(directory)
    }
}

#[cfg(unix)]
fn device_of(metadata: &Metadata) -> u64 {
    std::os::unix::fs::MetadataExt::dev(metadata)
}

#[cfg(not(unix))]
const fn device_of(_metadata: &Metadata) -> u64 {
    0
}

/// Metadata of `path`, which must itself be a directory and not a link to one.
fn real_directory(path: &Path) -> Result<Metadata, String> {
    let metadata = std::fs::symlink_metadata(path).map_err(|err| {
        if err.kind() == ErrorKind::NotFound {
            format!("'{}' does not exist", path.display())
        } else {
            format!("cannot inspect '{}': {err}", path.display())
        }
    })?;
    if metadata.is_symlink() {
        return Err(format!(
            "'{}' is a symlink; a real directory is required",
            path.display()
        ));
    }
    if !metadata.is_dir() {
        return Err(format!("'{}' is not a directory", path.display()));
    }
    Ok(metadata)
}

/// Writes, syncs and deletes a small file in `directory`.
fn probe_write(directory: &Path) -> Result<(), String> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    let probe = directory.join(format!(
        ".nativelink-volume-probe-{}-{nanos}",
        std::process::id()
    ));
    let failed = |step: &str, err: std::io::Error| {
        format!("cannot {step} probe file '{}': {err}", probe.display())
    };

    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
        .map_err(|err| failed("create", err))?;
    let written = file
        .write_all(b"nativelink\n")
        .map_err(|err| failed("write", err))
        .and_then(|()| file.sync_all().map_err(|err| failed("sync", err)));
    drop(file);
    let removed = std::fs::remove_file(&probe).map_err(|err| failed("delete", err));
    written.and(removed)
}

fn inspect(mount_point: &str, data_path: &str, mounts: &impl MountLookup) -> Result<(), String> {
    // Rebuilding from components drops trailing slashes, which would otherwise
    // make `symlink_metadata` follow a symlink.
    let mount_point: PathBuf = Path::new(mount_point).components().collect();
    let data_path: PathBuf = Path::new(data_path).components().collect();
    for path in [&mount_point, &data_path] {
        if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
            return Err(format!(
                "'{}' must be an absolute path without '..'",
                path.display()
            ));
        }
    }
    let below_mount_point = data_path.strip_prefix(&mount_point).map_err(|_| {
        format!(
            "data_path is not inside mount_point '{}'",
            mount_point.display()
        )
    })?;

    let volume = device_of(&real_directory(&mount_point)?);
    mounts.require_separate_volume(&mount_point)?;

    let mut current = mount_point.clone();
    for part in below_mount_point.components() {
        current.push(part);
        if device_of(&real_directory(&current)?) != volume {
            return Err(format!(
                "'{}' is not on the volume mounted at '{}'",
                current.display(),
                mount_point.display()
            ));
        }
    }
    probe_write(&data_path)
}

/// Succeeds only if the configured volume is mounted and writable.
///
/// The file operations run on a blocking thread because a stalled drive can
/// hold them forever. After `deadline` this returns a refusal while that thread
/// is still blocked, so the caller must exit rather than shut the runtime down.
///
/// # Errors
///
/// Returns the path and the reason the process must not start.
pub async fn check_required_volume(
    config: &RequiredVolumeConfig,
    mounts: impl MountLookup,
    deadline: Duration,
) -> Result<(), VolumeRefusal> {
    let mount_point = config.mount_point.clone();
    let data_path = config
        .data_path
        .clone()
        .unwrap_or_else(|| mount_point.clone());
    let path = PathBuf::from(&data_path);
    let check = spawn_blocking!("required_volume_check", move || {
        inspect(&mount_point, &data_path, &mounts)
    });
    let result = match tokio::time::timeout(deadline, check).await {
        Ok(Ok(result)) => result,
        Ok(Err(err)) => Err(format!("the check did not complete: {err}")),
        Err(_) => Err(format!(
            "the check did not finish within {deadline:?}; the drive may be stalled"
        )),
    };
    result.map_err(|reason| VolumeRefusal { path, reason })
}
