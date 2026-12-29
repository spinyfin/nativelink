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

//! Shared by the tests that run the `nativelink` binary as a process.

use std::env;
use std::path::PathBuf;

pub(crate) fn nativelink_bin() -> PathBuf {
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

pub(crate) fn test_tmpdir() -> PathBuf {
    env::var("TEST_TMPDIR").map_or_else(|_| env::temp_dir(), PathBuf::from)
}
