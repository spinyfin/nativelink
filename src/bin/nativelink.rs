// Copyright 2024 Trace Machina, Inc. All rights reserved.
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

// The worker's action future is a long chain of combinators; proving it
// Send for the spawn walks the whole chain, and the default limit of 128 is
// a few steps short of it on the sanitizer toolchain.
#![recursion_limit = "256"]

use clap::Parser;
use futures::future::try_join_all;
use mimalloc::MiMalloc;
use nativelink_config::cas_server::{CasConfig, GlobalConfig};
use nativelink_config::stores::ConfigDigestHashFunction;
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_util::common::fs::set_open_file_limit;
use nativelink_util::digest_hasher::{DigestHasherFunc, set_default_digest_hasher_func};
use nativelink_util::fs;
use nativelink_util::required_volume::{
    REQUIRED_VOLUME_CHECK_DEADLINE, SystemMounts, check_required_volume,
};
#[cfg(target_family = "unix")]
use nativelink_util::shutdown_guard::Priority;
use nativelink_util::shutdown_guard::ShutdownGuard;
use nativelink_util::store_trait::{
    DEFAULT_DIGEST_SIZE_HEALTH_CHECK_CFG, set_default_digest_size_health_check,
};
use nativelink_util::telemetry::init_tracing;
use tokio::select;
#[cfg(target_family = "unix")]
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::oneshot::Sender;
use tokio::sync::{broadcast, oneshot};
#[cfg(target_family = "unix")]
use tracing::warn;
use tracing::{error, trace_span};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Broadcast Channel Capacity
/// Note: The actual capacity may be greater than the provided capacity.
const BROADCAST_CAPACITY: usize = 1;

fn install_default_rustls_crypto_provider() {
    drop(tokio_rustls::rustls::crypto::ring::default_provider().install_default());
}

/// Backend for bazel remote execution / cache API.
#[derive(Parser, Debug)]
#[clap(
    author = "Trace Machina, Inc. <nativelink@tracemachina.com>",
    version,
    about,
    long_about = None
)]
struct Args {
    /// Config file to use.
    #[clap(value_parser, required_unless_present = "tcp_probe")]
    config_file: Option<String>,

    /// Retry TCP access for Local Network authorization without starting a worker.
    #[clap(long, conflicts_with = "config_file")]
    tcp_probe: Option<std::net::SocketAddr>,
}

async fn inner_main(
    cfg: CasConfig,
    shutdown_tx: broadcast::Sender<ShutdownGuard>,
    shutdown_rx: broadcast::Receiver<ShutdownGuard>,
    scheduler_shutdown_tx: Sender<bool>,
) -> Result<(), Error> {
    let server =
        nativelink::build_server(cfg, shutdown_tx, shutdown_rx, scheduler_shutdown_tx).await?;

    let result = select! {
        result = try_join_all(server.root_futures) => result.map(|_| ()),
        result = server.single_use_complete_rx, if server.single_use_enabled => {
            result.map_err(|err| make_err!(Code::Internal, "Single-use worker completion channel closed: {err}"))
        },
    };
    if let Err(e) = result {
        panic!("{e:?}");
    }

    Ok(())
}

fn get_config(args: &Args) -> Result<CasConfig, Error> {
    CasConfig::try_from_json5_file(args.config_file.as_deref().unwrap_or_default())
}

fn main() -> Result<(), Box<dyn core::error::Error>> {
    let args = Args::parse();
    if let Some(address) = args.tcp_probe {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            match std::net::TcpStream::connect_timeout(&address, std::time::Duration::from_secs(1))
            {
                Ok(_stream) => break,
                Err(error) => {
                    if std::time::Instant::now() >= deadline {
                        return Err(error.into());
                    }
                    std::thread::sleep(std::time::Duration::from_secs(1));
                }
            }
        }
        std::io::Write::write_all(
            &mut std::io::stdout().lock(),
            format!("NATIVELINK_TCP_OK {address}\n").as_bytes(),
        )?;
        return Ok(());
    }
    install_default_rustls_crypto_provider();

    // Set QoS to USER_INITIATED on the main thread *before* the tokio
    // runtime is built so the spawned worker threads inherit P-core
    // scheduling preference via pthread QoS inheritance on Apple
    // Silicon. `on_thread_start` below is a belt-and-suspenders hook
    // for any thread that misses the inherited class (e.g. tokio
    // blocking pool threads created lazily). No-op on non-macOS.
    let _ = nativelink_worker::qos::set_user_initiated();

    #[expect(clippy::disallowed_methods, reason = "starting main runtime")]
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .on_thread_start(|| {
            let _ = nativelink_worker::qos::set_user_initiated();
        })
        .enable_all()
        .build()?;

    // The OTLP exporters need to run in a Tokio context
    // Do this first so all the other logging works
    #[expect(clippy::disallowed_methods, reason = "tracing init on main runtime")]
    runtime.block_on(async { tokio::spawn(async { init_tracing().await }).await? })?;

    let mut cfg = get_config(&args)?;

    // Nothing may create a store or work directory, or register a worker,
    // before this passes. It also runs before the signal handlers are
    // installed, so a SIGTERM still ends a process waiting on a stalled drive.
    if let Some(required_volume) = &cfg.required_volume {
        #[expect(clippy::disallowed_methods, reason = "startup check on main runtime")]
        let checked = runtime.block_on(check_required_volume(
            required_volume,
            SystemMounts,
            REQUIRED_VOLUME_CHECK_DEADLINE,
        ));
        if let Err(refusal) = checked {
            error!("Refusing to start: {refusal}");
            // Not a return: dropping the runtime would wait for a thread that
            // a stalled drive is still blocking.
            std::process::exit(1);
        }
    }

    let global_cfg = if let Some(global_cfg) = &mut cfg.global {
        if global_cfg.max_open_files == 0 {
            global_cfg.max_open_files = fs::DEFAULT_OPEN_FILE_LIMIT;
        }
        if global_cfg.default_digest_size_health_check == 0 {
            global_cfg.default_digest_size_health_check = DEFAULT_DIGEST_SIZE_HEALTH_CHECK_CFG;
        }

        *global_cfg
    } else {
        GlobalConfig {
            max_open_files: fs::DEFAULT_OPEN_FILE_LIMIT,
            default_digest_hash_function: None,
            default_digest_size_health_check: DEFAULT_DIGEST_SIZE_HEALTH_CHECK_CFG,
        }
    };
    set_open_file_limit(global_cfg.max_open_files);
    set_default_digest_hasher_func(DigestHasherFunc::from(
        global_cfg
            .default_digest_hash_function
            .unwrap_or(ConfigDigestHashFunction::Sha256),
    ))?;
    set_default_digest_size_health_check(global_cfg.default_digest_size_health_check)?;

    // Keep the initial receiver so a SIGTERM that arrives before
    // `build_server` polls it is queued instead of dropped. That
    // receiver is the one `build_server` waits on.
    let (shutdown_tx, shutdown_rx) = broadcast::channel::<ShutdownGuard>(BROADCAST_CAPACITY);
    #[cfg(target_family = "unix")]
    let shutdown_tx_clone = shutdown_tx.clone();
    #[cfg(target_family = "unix")]
    let mut shutdown_guard = ShutdownGuard::default();

    let (scheduler_shutdown_tx, scheduler_shutdown_rx) = oneshot::channel();

    // Not used in non-unix targets
    #[cfg(not(target_family = "unix"))]
    drop(scheduler_shutdown_rx);

    // SIGINT takes the SIGTERM path: a worker stopped from a terminal
    // drains like one stopped by its supervisor. A second SIGINT during
    // the drain exits at once, for the operator who meant it.
    //
    // `signal()` installs the process handlers. Register them before
    // `inner_main` can listen; a spawned task that calls `signal()` after
    // startup continues leaves a window where SIGTERM uses the default
    // action and the process dies without 143.
    #[cfg(target_family = "unix")]
    let (mut sigterm, mut sigint) = {
        let _enter = runtime.enter();
        (
            signal(SignalKind::terminate()).expect("Failed to listen to SIGTERM"),
            signal(SignalKind::interrupt()).expect("Failed to listen to SIGINT"),
        )
    };
    #[cfg(target_family = "unix")]
    #[expect(clippy::disallowed_methods, reason = "signal handler on main runtime")]
    runtime.spawn(async move {
        let exit_code = tokio::select! {
            _ = sigterm.recv() => { warn!("Process terminated via SIGTERM"); 143 }
            _ = sigint.recv() => { warn!("Process terminated via SIGINT, draining; send it again to exit at once"); 130 }
        };
        tokio::spawn(async move {
            sigint.recv().await;
            eprintln!("User terminated process via second SIGINT");
            std::process::exit(130);
        });
        drop(shutdown_tx_clone.send(shutdown_guard.clone()));
        let was_running = scheduler_shutdown_rx
            .await
            .expect("Failed to receive scheduler shutdown");
        if was_running {
            let () = shutdown_guard.wait_for(Priority::P0).await;
        }
        warn!("Successfully shut down nativelink.");
        std::process::exit(exit_code);
    });

    #[expect(clippy::disallowed_methods, reason = "waiting on everything to finish")]
    runtime
        .block_on(async {
            trace_span!("main")
                .in_scope(|| async {
                    inner_main(cfg, shutdown_tx, shutdown_rx, scheduler_shutdown_tx).await
                })
                .await
        })
        .err_tip(|| "main() function failed")?;
    Ok(())
}
