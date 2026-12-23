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

use core::hint::black_box;
use core::time::Duration;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;

use nativelink_macro::nativelink_test;
use nativelink_worker::process_table::{
    ProcessTableCache, live_process_table, process_exists, read_process_cpu_ticks,
    read_process_memory_bound_kb, read_process_memory_kb, ticks_to_millis, worker_pgid,
};
use nativelink_worker::running_actions_manager::{ProcEntry, action_membership_live};

/// A child that idles for longer than any test here runs, spawned the way
/// an action is: as its own process group where the platform has them.
fn spawn_idle_child() -> Child {
    #[cfg(target_family = "unix")]
    let mut command = {
        use std::os::unix::process::CommandExt;
        let mut command = Command::new("sleep");
        command.arg("30").process_group(0);
        command
    };
    #[cfg(target_family = "windows")]
    let mut command = {
        let mut command = Command::new("ping");
        command.args(["-n", "30", "127.0.0.1"]);
        command
    };
    command
        .stdout(Stdio::null())
        .spawn()
        .expect("the idle child spawns")
}

const CPU_WORK_TARGET: Duration = Duration::from_millis(300);
const SPIN_DEADLINE: Duration = Duration::from_mins(1);

#[derive(Clone, Copy, Debug)]
struct CpuWorkSample {
    cpu_ms: u128,
    wall_ms: u128,
}

#[cfg(target_family = "unix")]
fn process_cpu_time() -> Duration {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, initialized `timespec` that outlives the call.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &raw mut ts) };
    assert_eq!(
        status,
        0,
        "clock_gettime(CLOCK_PROCESS_CPUTIME_ID) failed: {}",
        std::io::Error::last_os_error()
    );
    let secs = u64::try_from(ts.tv_sec).expect("process CPU clock seconds are non-negative");
    let nanos = u32::try_from(ts.tv_nsec).expect("process CPU clock nanoseconds fit in u32");
    Duration::new(secs, nanos)
}

#[cfg(target_family = "windows")]
fn process_cpu_time() -> Duration {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessTimes};

    let mut created = FILETIME::default();
    let mut exited = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: `GetCurrentProcess` returns a pseudo-handle valid for the
    // lifetime of the process, and all out pointers outlive the call.
    let ok = unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            &raw mut created,
            &raw mut exited,
            &raw mut kernel,
            &raw mut user,
        )
    };
    assert_ne!(
        ok,
        0,
        "GetProcessTimes(GetCurrentProcess()) failed: {}",
        std::io::Error::last_os_error()
    );
    let filetime_ticks =
        |time: FILETIME| (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime);
    let total_100ns = filetime_ticks(kernel).saturating_add(filetime_ticks(user));
    Duration::from_nanos(total_100ns.saturating_mul(100))
}

fn available_parallelism() -> usize {
    std::thread::available_parallelism().map_or(0, std::num::NonZeroUsize::get)
}

fn format_cpu_sample(test_name: &str, code_cpu_ms: Option<u64>, sample: CpuWorkSample) -> String {
    let code_cpu_ms = code_cpu_ms.map_or_else(|| "unavailable".to_owned(), |ms| ms.to_string());
    format!(
        "PROCESS_TABLE_CPU_SAMPLE test={test_name} code_cpu_ms={code_cpu_ms} clock_cpu_ms={} wall_ms={} available_cpus={}",
        sample.cpu_ms,
        sample.wall_ms,
        available_parallelism()
    )
}

/// Keeps this thread busy until the process has consumed `target` of CPU time
/// according to an OS clock independent of `process_table`, failing after
/// `SPIN_DEADLINE` of wall-clock time.
fn spin_for_cpu_time(test_name: &str, target: Duration) -> CpuWorkSample {
    let wall_start = std::time::Instant::now();
    let deadline = wall_start + SPIN_DEADLINE;
    let cpu_start = process_cpu_time();
    let mut spin = 0u64;
    loop {
        for _ in 0..10_000 {
            spin = black_box(spin.wrapping_add(1));
        }
        let cpu_elapsed = process_cpu_time().saturating_sub(cpu_start);
        let wall_elapsed = wall_start.elapsed();
        let sample = CpuWorkSample {
            cpu_ms: cpu_elapsed.as_millis(),
            wall_ms: wall_elapsed.as_millis(),
        };
        if cpu_elapsed >= target {
            return sample;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out after {} ms waiting for {} ms of process CPU time\n{}",
            sample.wall_ms,
            target.as_millis(),
            format_cpu_sample(test_name, None, sample)
        );
    }
}

/// The scan finds this process in the worker's own group, and a child it
/// spawned as its own group with this process as its parent; the child
/// alone is an action's member, holds memory, and stops existing once it is
/// killed and waited for.
#[test]
fn the_table_links_a_spawned_child_to_its_parent() {
    let mut child = spawn_idle_child();
    let child_pid = child.id();
    let own_pid = std::process::id();

    let table = live_process_table();
    let find = |pid: u32| {
        table
            .iter()
            .find(|(entry, _)| entry.pid == pid)
            .map(|(entry, _)| *entry)
    };
    let own = find(own_pid).expect("the scan lists this process");
    let listed_child = find(child_pid).expect("the scan lists the child");
    let members = action_membership_live(&[child_pid]).pids;
    let child_memory_kb = read_process_memory_kb(child_pid);
    let existed = process_exists(child_pid);

    child.kill().expect("the child is killed");
    child.wait().expect("the child is waited for");
    drop(child);

    assert_eq!(own.pgrp, worker_pgid(), "{own:?}");
    #[cfg(target_family = "unix")]
    assert_eq!(own.ppid, std::os::unix::process::parent_id(), "{own:?}");
    assert_eq!(listed_child.ppid, own_pid, "{listed_child:?}");
    assert_eq!(listed_child.pgrp, child_pid, "{listed_child:?}");
    assert!(members.contains(&child_pid), "{members:?}");
    assert!(!members.contains(&own_pid), "{members:?}");
    assert!(
        child_memory_kb.is_some_and(|kb| kb > 0),
        "{child_memory_kb:?}"
    );
    assert!(existed);
    assert!(!process_exists(child_pid));
}

/// The CPU time the scan reports for this process grows by about the work
/// it does, in milliseconds once converted.
#[test]
fn cpu_time_grows_with_the_work_done() {
    const TEST_NAME: &str = "cpu_time_grows_with_the_work_done";
    let own_pid = std::process::id();
    let own_ticks = || {
        live_process_table()
            .into_iter()
            .find(|(entry, _)| entry.pid == own_pid)
            .and_then(|(_, ticks)| ticks)
            .expect("this process's CPU time is readable")
    };
    let before = own_ticks();
    let sample = spin_for_cpu_time(TEST_NAME, CPU_WORK_TARGET);
    let spent_ms = ticks_to_millis(own_ticks()) - ticks_to_millis(before);
    // Clock ticks are 10 ms on Linux and the independent clock counts all
    // threads in the process, so allow well under the 300 ms target.
    assert!(
        spent_ms >= 100,
        "{spent_ms} ms\n{}",
        format_cpu_sample(TEST_NAME, Some(spent_ms), sample)
    );
    assert!(read_process_memory_kb(own_pid).is_some_and(|kb| kb > 0));
}

/// Samplers that ask at once while no snapshot is fresh share the one scan
/// the first of them starts, and later ones reuse it while it is young.
#[nativelink_test]
async fn concurrent_callers_share_one_scan() {
    let cache = Arc::new(ProcessTableCache::new(Duration::MAX));
    let tables = futures::future::join_all((0..8).map(|_| {
        let cache = cache.clone();
        async move { cache.current().await }
    }))
    .await;
    let first = &tables[0];
    assert!(!first.is_empty());
    for table in &tables {
        assert!(Arc::ptr_eq(first, table));
    }
    assert!(Arc::ptr_eq(first, &cache.current().await));
}

/// A snapshot older than the cache's age is never served; the next caller
/// scans again.
#[nativelink_test]
async fn a_stale_snapshot_is_scanned_again() {
    let cache = ProcessTableCache::new(Duration::ZERO);
    let first = cache.current().await;
    let second = cache.current().await;
    assert!(!Arc::ptr_eq(&first, &second));
}

/// A snapshot keeps the CPU time it was taken with, so work done since only
/// shows in a fresh read, which is why the sampler reads its members' CPU
/// time fresh.
#[nativelink_test]
async fn cpu_time_read_fresh_moves_past_a_held_snapshot() {
    const TEST_NAME: &str = "cpu_time_read_fresh_moves_past_a_held_snapshot";
    let own_pid = std::process::id();
    let own_ticks = |table: &[(ProcEntry, Option<u64>)]| {
        table
            .iter()
            .find(|(entry, _)| entry.pid == own_pid)
            .and_then(|(_, ticks)| *ticks)
            .expect("this process's CPU time is in the snapshot")
    };
    let cache = ProcessTableCache::new(Duration::MAX);
    let before = own_ticks(&cache.current().await);
    let sample = spin_for_cpu_time(TEST_NAME, CPU_WORK_TARGET);
    let held = own_ticks(&cache.current().await);
    let fresh = read_process_cpu_ticks(own_pid).expect("this process's CPU time is readable");
    assert_eq!(held, before);
    let spent_ms = ticks_to_millis(fresh) - ticks_to_millis(before);
    assert!(
        spent_ms >= 100,
        "{spent_ms} ms\n{}",
        format_cpu_sample(TEST_NAME, Some(spent_ms), sample)
    );
}

/// The cheap figure the sampler reads first is never below the exact one,
/// for this process or for a child that shares no pages with it.
#[test]
fn the_memory_bound_covers_the_exact_figure() {
    // Linux counts RSS per CPU and, before 6.16, reads it without the
    // updates each CPU has pending, so it can trail `Pss` by that much.
    const COUNTER_LAG_KB: u64 = 16 * 1024;
    let mut child = spawn_idle_child();
    let pids = [std::process::id(), child.id()];
    let readings: Vec<_> = pids
        .iter()
        .map(|&pid| {
            (
                read_process_memory_bound_kb(pid),
                read_process_memory_kb(pid),
            )
        })
        .collect();
    child.kill().expect("the child is killed");
    child.wait().expect("the child is waited for");

    for (bound_kb, exact_kb) in readings {
        let (Some(bound_kb), Some(exact_kb)) = (bound_kb, exact_kb) else {
            panic!("both figures are readable: {bound_kb:?} {exact_kb:?}");
        };
        assert!(exact_kb > 0);
        assert!(
            exact_kb <= bound_kb + COUNTER_LAG_KB,
            "{exact_kb} > {bound_kb}"
        );
    }
}
