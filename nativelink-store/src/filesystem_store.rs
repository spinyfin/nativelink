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

use core::cmp;
use core::fmt::{Debug, Display, Formatter};
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::sync::{Arc, Weak};
use std::time::{Instant, SystemTime};

use async_lock::RwLock;
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::future::join_all;
use futures::stream::StreamExt;
use futures::{Future, TryFutureExt};
use nativelink_config::stores::FilesystemSpec;
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_metric::MetricsComponent;
use nativelink_util::buf_channel::{
    DropCloserReadHalf, DropCloserWriteHalf, make_buf_channel_pair,
};
use nativelink_util::common::{DigestInfo, fs};
use nativelink_util::evicting_map::{EvictingMap, EvictionSnapshot, LenEntry};
use nativelink_util::fs::FileSlot;
use nativelink_util::health_utils::{HealthRegistryBuilder, HealthStatus, HealthStatusIndicator};
#[cfg(unix)]
use nativelink_util::store_trait::RemoveItemCallback;
use nativelink_util::store_trait::{
    RemoveCallback, StoreDriver, StoreKey, StoreKeyBorrow, StoreOptimizations, UploadSizeInfo,
};
use nativelink_util::{background_spawn, spawn_blocking};
use tokio::io::{AsyncReadExt, AsyncWriteExt, Take};
use tokio::sync::{Mutex as TokioMutex, Notify, Semaphore, watch};
use tokio::time::{sleep, timeout};
use tracing::{debug, error, info, trace, warn};

use crate::callback_utils::RemoveCallbackHolder;
use crate::cas_utils::is_zero_digest;
use crate::filesystem_store_index::{
    EntryToPersist, GENERATION_WATERMARK_STEP, HydrationSlot, LoadedPersistedIndex,
    PERSISTED_INDEX_FILE, PersistedSnapshot, capture_content_fingerprints,
    compute_background_generation_floor, digest_key_from_record, system_time_to_unix_secs,
    try_load_persisted_index_sync, unix_secs_to_system_time, version_from_u8,
    write_generation_watermark_sync, write_persisted_index_sync,
};

// Default size to allocate memory of the buffer when reading files.
const DEFAULT_BUFF_SIZE: usize = 32 * 1024;
// Default block size of all major filesystems is 4KB
const DEFAULT_BLOCK_SIZE: u64 = 4 * 1024;

pub const STR_FOLDER_V1: &str = "s";
pub const DIGEST_FOLDER_V1: &str = "d";

pub const STR_FOLDER_V2: &str = "s2";
pub const DIGEST_FOLDER_V2: &str = "d2";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Version {
    Flat,
    V1,
    V2,
}

/// Suffix for the sibling directory that holds per-digest read-only
/// **executable** (0o555) variants of CAS blobs (see
/// [`FilesystemStore::get_executable_hardlink_source`]). It is a sibling of
/// `content_path` rather than a child so the normal content/temp scan and prune
/// logic never touches it. Cleared on writable startup; entries are
/// regenerable. If the wipe is blocked by a read-only filesystem, executable
/// variants are disabled so surviving files are never trusted.
#[cfg(unix)]
const EXECUTABLE_DIR_SUFFIX: &str = ".exec";

const MAX_CONCURRENT_VARIANT_LOOKUPS: usize = 32;

/// Rejects new `content_path` publishes once shutdown persistence starts, and
/// waits for in-flight publishes to finish. `unref()` never takes this gate:
/// tokio's write-preferring `RwLock` deadlocked when `emplace_file` held a
/// read guard across `insert_if` and the nested eviction `unref()` tried to
/// take the same lock after a shutdown writer had queued.
#[derive(Debug)]
struct ContentMutationGate {
    frozen: AtomicBool,
    in_flight: AtomicUsize,
    drain: Notify,
}

struct MutationPermit<'a> {
    gate: &'a ContentMutationGate,
}

impl ContentMutationGate {
    fn new() -> Self {
        Self {
            frozen: AtomicBool::new(false),
            in_flight: AtomicUsize::new(0),
            drain: Notify::new(),
        }
    }

    fn is_frozen(&self) -> bool {
        self.frozen.load(Ordering::SeqCst)
    }

    fn try_begin(&self) -> Option<MutationPermit<'_>> {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        if self.frozen.load(Ordering::SeqCst) {
            self.release_one();
            return None;
        }
        Some(MutationPermit { gate: self })
    }

    fn release_one(&self) {
        if self.in_flight.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.drain.notify_waiters();
        }
    }

    async fn freeze_and_drain(&self) {
        self.frozen.store(true, Ordering::SeqCst);
        loop {
            let notified = self.drain.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.in_flight.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }
}

impl Drop for MutationPermit<'_> {
    fn drop(&mut self) {
        self.gate.release_one();
    }
}

#[derive(Clone, Copy, Debug)]
pub enum FileType {
    Digest,
    String,
}

#[derive(Debug, MetricsComponent)]
pub struct SharedContext {
    // Used in testing to know how many active drop() spawns are running.
    // TODO(palfrey) It is probably a good idea to use a spin lock during
    // destruction of the store to ensure that all files are actually
    // deleted (similar to how it is done in tests).
    #[metric(help = "Number of active drop spawns")]
    pub active_drop_spawns: AtomicU64,
    #[metric(help = "Path to the configured temp path")]
    temp_path: String,
    #[metric(help = "Path to the configured content path")]
    content_path: String,
    /// Freezes `content_path` publishes while writing the clean-shutdown index.
    content_mutation_gate: ContentMutationGate,
}

#[derive(Eq, PartialEq, Debug)]
enum PathType {
    Content,
    Temp,
    Custom(OsString),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Generation(u64);

impl Generation {
    pub const fn new(generation: u64) -> Self {
        Self(generation)
    }

    pub const fn inner(&self) -> u64 {
        self.0
    }
}

impl Display for Generation {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// [`EncodedFilePath`] stores the path to the file
/// including the context, path type and key to the file.
/// The whole [`StoreKey`] is stored as opposed to solely
/// the [`DigestInfo`] so that it is more usable for things
/// such as BEP -see Issue #1108
#[derive(Debug)]
pub struct EncodedFilePath {
    shared_context: Arc<SharedContext>,
    path_type: PathType,
    key: StoreKey<'static>,
    generation: Generation,
    version: Version,
}

impl EncodedFilePath {
    #[inline]
    fn get_file_path(&self) -> Cow<'_, OsStr> {
        get_file_path_raw(
            &self.path_type,
            self.shared_context.as_ref(),
            &self.key,
            self.generation,
            self.version,
        )
    }
}

#[inline]
fn get_file_path_raw<'a>(
    path_type: &'a PathType,
    shared_context: &SharedContext,
    key: &StoreKey<'a>,
    generation: Generation,
    version: Version,
) -> Cow<'a, OsStr> {
    let folder = match path_type {
        PathType::Content => &shared_context.content_path,
        PathType::Temp => &shared_context.temp_path,
        PathType::Custom(path) => return Cow::Borrowed(path),
    };
    Cow::Owned(to_full_path_from_key(folder, key, generation, version))
}

impl Drop for EncodedFilePath {
    fn drop(&mut self) {
        // `drop()` can be called during shutdown, so we use `path_type` flag to know if the
        // file actually needs to be deleted.
        if self.path_type == PathType::Content {
            return;
        }

        let file_path = self.get_file_path().to_os_string();
        let shared_context = self.shared_context.clone();
        // .fetch_add returns previous value, so we add one to get approximate current value
        let current_active_drop_spawns = shared_context
            .active_drop_spawns
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        debug!(
            %current_active_drop_spawns,
            ?file_path,
            "Spawned a filesystem_delete_file"
        );
        background_spawn!("filesystem_delete_file", async move {
            match fs::remove_file(&file_path).await {
                Ok(()) => debug!(?file_path, "File deleted"),
                // The file already being gone is the desired end state of a
                // delete, not a failure — e.g. an entry marked Temp after an
                // already-gone unref points at a path that was never created.
                Err(err) if err.code == Code::NotFound => {
                    debug!(?file_path, "File already gone, nothing to delete");
                }
                Err(err) => error!(?file_path, ?err, "Failed to delete file"),
            }
            // .fetch_sub returns previous value, so we subtract one to get approximate current value
            let current_active_drop_spawns = shared_context
                .active_drop_spawns
                .fetch_sub(1, Ordering::Relaxed)
                - 1;
            debug!(
                ?current_active_drop_spawns,
                ?file_path,
                "Dropped a filesystem_delete_file"
            );
        });
    }
}

/// This creates the file path from the [`StoreKey`]. If
/// it is a string, the string, prefixed with [`STR_PREFIX`]
/// for backwards compatibility, is stored.
///
/// If it is a [`DigestInfo`], it is prefixed by [`DIGEST_PREFIX`]
/// followed by the string representation of a digest - the hash in hex,
/// a hyphen then the size in bytes
///
/// Previously, only the string representation of the [`DigestInfo`] was
/// used with no prefix
#[inline]
fn to_full_path_from_key(
    folder: &str,
    key: &StoreKey<'_>,
    generation: Generation,
    version: Version,
) -> OsString {
    match (key, version) {
        (StoreKey::Digest(digest_info), Version::Flat) => format!("{folder}/{digest_info}"),
        (StoreKey::Str(str), Version::Flat) => format!("{folder}/{str}"),
        (StoreKey::Str(str), Version::V2) => {
            format!("{folder}/{STR_FOLDER_V2}/{str}-{generation}")
        }
        (StoreKey::Str(str), Version::V1) => format!("{folder}/{STR_FOLDER_V1}/{str}"),
        (StoreKey::Digest(digest_info), Version::V2) => {
            format!("{folder}/{DIGEST_FOLDER_V2}/{digest_info}-{generation}")
        }
        (StoreKey::Digest(digest_info), Version::V1) => {
            format!("{folder}/{DIGEST_FOLDER_V1}/{digest_info}")
        }
    }
    .into()
}

pub trait FileEntry: LenEntry + Send + Sync + Debug + 'static {
    /// Responsible for creating the underlying `FileEntry`.
    fn create(
        data_size: u64,
        block_size: u64,
        generation: Generation,
        encoded_file_path: RwLock<EncodedFilePath>,
    ) -> Self;

    /// Creates a (usually) temp file, opens it and returns the path to the temp file.
    fn make_and_open_file(
        block_size: u64,
        generation: Generation,
        encoded_file_path: EncodedFilePath,
    ) -> impl Future<Output = Result<(Self, FileSlot, OsString), Error>> + Send
    where
        Self: Sized;

    /// Returns the file generation.
    fn generation(&self) -> Generation;

    /// Returns the underlying size of the data in bytes
    fn data_size(&self) -> u64;

    /// Returns the underlying reference to the size of the data in bytes
    fn data_size_mut(&mut self) -> &mut u64;

    /// Returns the actual size of the underlying file on the disk after accounting for filesystem block size.
    fn size_on_disk(&self) -> u64;

    fn set_inserted_at(&mut self, _at: Option<SystemTime>) {}

    /// Gets the underlying `EncodedfilePath`.
    fn get_encoded_file_path(&self) -> &RwLock<EncodedFilePath>;

    /// Returns a reader that will read part of the underlying file.
    fn read_file_part(
        &self,
        offset: u64,
        length: u64,
    ) -> impl Future<Output = Result<Take<FileSlot>, Error>> + Send;

    /// This function is a safe way to extract the file name of the underlying file. To protect users from
    /// accidentally creating undefined behavior we encourage users to do the logic they need to do with
    /// the filename inside this function instead of extracting the filename and doing the logic outside.
    /// This is because the filename is not guaranteed to exist after this function returns, however inside
    /// the callback the file is always guaranteed to exist and immutable.
    /// DO NOT USE THIS FUNCTION TO EXTRACT THE FILENAME AND STORE IT FOR LATER USE.
    fn get_file_path_locked<
        T,
        Fut: Future<Output = Result<T, Error>> + Send,
        F: FnOnce(OsString) -> Fut + Send,
    >(
        &self,
        handler: F,
    ) -> impl Future<Output = Result<T, Error>> + Send;
}

pub struct FileEntryImpl {
    data_size: u64,
    inserted_at: Option<SystemTime>,
    block_size: u64,
    // We lock around this as it gets rewritten when we move between temp and content types
    encoded_file_path: RwLock<EncodedFilePath>,
    generation: Generation,
}

impl FileEntryImpl {
    pub fn get_shared_context_for_test(&mut self) -> Arc<SharedContext> {
        self.encoded_file_path.get_mut().shared_context.clone()
    }
}

impl FileEntry for FileEntryImpl {
    fn create(
        data_size: u64,
        block_size: u64,
        generation: Generation,
        encoded_file_path: RwLock<EncodedFilePath>,
    ) -> Self {
        Self {
            data_size,
            inserted_at: Some(SystemTime::now()),
            block_size,
            encoded_file_path,
            generation,
        }
    }

    /// This encapsulates the logic for the edge case of if the file fails to create
    /// the cleanup of the file is handled without creating a `FileEntry`, which would
    /// try to cleanup the file as well during `drop()`.
    async fn make_and_open_file(
        block_size: u64,
        generation: Generation,
        encoded_file_path: EncodedFilePath,
    ) -> Result<(Self, FileSlot, OsString), Error> {
        let temp_full_path = encoded_file_path.get_file_path().to_os_string();
        let temp_file_result = fs::create_file(temp_full_path.clone())
            .or_else(|mut err| async {
                let remove_result = fs::remove_file(&temp_full_path).await.err_tip(|| {
                    format!(
                        "Failed to remove file {} in filesystem store",
                        temp_full_path.display()
                    )
                });
                if let Err(remove_err) = remove_result {
                    err = err.merge(remove_err);
                }
                warn!(?err, ?block_size, ?temp_full_path, "Failed to create file",);
                Err(err).err_tip(|| {
                    format!(
                        "Failed to create {} in filesystem store",
                        temp_full_path.display()
                    )
                })
            })
            .await?;

        Ok((
            <Self as FileEntry>::create(
                0, /* Unknown yet, we will fill it in later */
                block_size,
                generation,
                RwLock::new(encoded_file_path),
            ),
            temp_file_result,
            temp_full_path,
        ))
    }

    fn data_size(&self) -> u64 {
        self.data_size
    }

    fn generation(&self) -> Generation {
        self.generation
    }

    fn data_size_mut(&mut self) -> &mut u64 {
        self.inserted_at = Some(SystemTime::now());
        &mut self.data_size
    }

    fn set_inserted_at(&mut self, at: Option<SystemTime>) {
        self.inserted_at = at;
    }

    fn size_on_disk(&self) -> u64 {
        self.data_size.div_ceil(self.block_size) * self.block_size
    }

    fn get_encoded_file_path(&self) -> &RwLock<EncodedFilePath> {
        &self.encoded_file_path
    }

    fn read_file_part(
        &self,
        offset: u64,
        length: u64,
    ) -> impl Future<Output = Result<Take<FileSlot>, Error>> + Send {
        self.get_file_path_locked(move |full_content_path| async move {
            let file = fs::open_file(&full_content_path, offset, length)
                .await
                .err_tip(|| {
                    format!(
                        "Failed to open file in filesystem store {}",
                        full_content_path.display()
                    )
                })?;
            Ok(file)
        })
    }

    async fn get_file_path_locked<
        T,
        Fut: Future<Output = Result<T, Error>> + Send,
        F: FnOnce(OsString) -> Fut + Send,
    >(
        &self,
        handler: F,
    ) -> Result<T, Error> {
        let encoded_file_path = self.get_encoded_file_path().read().await;
        handler(encoded_file_path.get_file_path().to_os_string()).await
    }
}

impl Debug for FileEntryImpl {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), core::fmt::Error> {
        f.debug_struct("FileEntryImpl")
            .field("data_size", &self.data_size)
            .field("encoded_file_path", &"<behind mutex>")
            .finish()
    }
}

fn make_temp_digest(mut digest: DigestInfo) -> DigestInfo {
    static DELETE_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut hash = *digest.packed_hash();
    hash[24..].clone_from_slice(
        &DELETE_FILE_COUNTER
            .fetch_add(1, Ordering::Relaxed)
            .to_le_bytes(),
    );
    digest.set_packed_hash(*hash);
    digest
}

pub fn make_temp_key(key: &StoreKey) -> StoreKey<'static> {
    StoreKey::Digest(make_temp_digest(key.borrow().into_digest()))
}

/// Group-commit flush coalescer (macOS only).
///
/// On macOS, `File::sync_all` issues `fcntl(F_FULLFSYNC)` — a full
/// device-cache flush — once per call. The flush is serialized at the
/// device, costs multiple milliseconds, and dominates uploads of many
/// small blobs (a 4,400-tiny-file action input tree spends ~12s of its
/// ~14.5s materialization in these flushes). Linux does not have this
/// problem because concurrent `fsync` calls coalesce inside the
/// filesystem journal's group commit.
///
/// This applies the same group-commit idea in userspace, exploiting an
/// asymmetry in `F_FULLFSYNC`: writing a file's pages to the storage
/// device is per-file work (plain `fsync(2)`, cheap), while the expensive
/// device-cache drain is device-wide by nature. Each writer first pushes
/// its own data to the device with `fsync(2)`, then joins the current
/// commit round; a single long-lived flusher task per DEVICE issues one
/// `F_FULLFSYNC` (on a dedicated sentinel file) per round, covering every
/// previously-`fsync`ed blob at once. Rounds self-batch exactly like a
/// journal: while one flush is running, later writers accumulate into
/// the next round.
///
/// The coalescer (and its flusher task) is per store instance. Sharing
/// one coalescer across all stores on a device would amortize further —
/// the flush is device-wide — but a process-global flusher task cannot
/// safely outlive the tokio runtime that spawned it (multiple runtimes
/// coexist in one process, e.g. one per test); doing this correctly
/// needs a runtime-agnostic flusher (a dedicated OS thread) and is left
/// as a follow-up.
///
/// Durability is identical to per-file `F_FULLFSYNC`: a writer only
/// proceeds (and only renames its blob into the content directory) after
/// a device-cache flush that started after its own `fsync(2)` completed.
#[cfg(target_os = "macos")]
#[derive(Debug)]
struct FlushCoalescer {
    /// The round currently accepting waiters. Swapped out by the flusher
    /// right before it flushes, so writers whose `fsync(2)` finished
    /// after the flush began land in the next round.
    current_round: parking_lot::Mutex<Arc<FlushRound>>,
    /// Wakes the flusher task. Writers notify after subscribing to their
    /// round, so a wakeup can never be observed before its waiter.
    wake: Arc<Notify>,
    /// Dedicated file the `F_FULLFSYNC` is issued on. A SIBLING of the
    /// store's content path (like the `.exec` variant directory), so
    /// neither the startup scan nor `move_old_cache`'s legacy root sweep
    /// ever sees it.
    sentinel: Arc<std::fs::File>,
    /// Number of device-wide barriers issued. Kept separately from the
    /// per-file `fsync(2)` count so tests can pin the coalescing invariant.
    full_flush_count: Arc<AtomicU64>,
}

#[cfg(target_os = "macos")]
#[derive(Debug)]
struct FlushRound {
    /// Broadcasts the flush outcome to every writer in the round.
    result_tx: watch::Sender<Option<Result<(), Error>>>,
}

#[cfg(target_os = "macos")]
impl FlushRound {
    fn new() -> Arc<Self> {
        let (result_tx, _) = watch::channel(None);
        Arc::new(Self { result_tx })
    }
}

/// Guarantees a [`FlushRound`]'s waiters always receive a result: if the
/// flusher task is cancelled at an await point (runtime shutdown), waiters
/// must get an error rather than pend forever — their own `Arc<FlushRound>`
/// keeps the channel alive, so a dropped-sender wakeup can never happen.
#[cfg(target_os = "macos")]
struct SendOnDrop(Option<Arc<FlushRound>>);

#[cfg(target_os = "macos")]
impl SendOnDrop {
    fn finish(mut self, result: Result<(), Error>) {
        if let Some(round) = self.0.take() {
            // Ignore send errors: every waiter may have been cancelled.
            drop(round.result_tx.send(Some(result)));
        }
    }
}

#[cfg(target_os = "macos")]
impl Drop for SendOnDrop {
    fn drop(&mut self) {
        if let Some(round) = self.0.take() {
            drop(round.result_tx.send(Some(Err(make_err!(
                Code::Internal,
                "Flush coalescer round task cancelled before completing"
            )))));
        }
    }
}

#[cfg(target_os = "macos")]
impl Drop for FlushCoalescer {
    fn drop(&mut self) {
        // Wake the flusher so it observes the dead Weak and exits instead
        // of parking forever.
        self.wake.notify_one();
    }
}

#[cfg(target_os = "macos")]
impl FlushCoalescer {
    /// Creates the coalescer for a store and spawns its flusher task on
    /// the current runtime (the same runtime the store's uploads run on).
    async fn for_content_path(content_path: &str) -> Result<Arc<Self>, Error> {
        // Sibling of `content_path` (never inside it): the startup scan
        // and `move_old_cache` sweep everything under the content root.
        let sentinel_path = format!("{content_path}.flush_sentinel");
        let sentinel = spawn_blocking!("filesystem_store_flush_sentinel_open", move || {
            std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&sentinel_path)
                .map_err(|e| {
                    make_err!(
                        Code::Internal,
                        "Failed to create flush sentinel {sentinel_path}: {e:?}"
                    )
                })
        })
        .await
        .err_tip(|| "Failed to join flush sentinel open task")??;

        let coalescer = Arc::new(Self {
            current_round: parking_lot::Mutex::new(FlushRound::new()),
            wake: Arc::new(Notify::new()),
            sentinel: Arc::new(sentinel),
            full_flush_count: Arc::new(AtomicU64::new(0)),
        });

        let weak = Arc::downgrade(&coalescer);
        let wake = coalescer.wake.clone();
        background_spawn!("filesystem_store_flush_coalescer", async move {
            loop {
                wake.notified().await;
                let Some(coalescer) = weak.upgrade() else {
                    return;
                };
                coalescer.flush_one_round().await;
                // Drop the strong ref before parking so the store can be
                // torn down while the flusher is idle.
            }
        });
        Ok(coalescer)
    }

    /// Waits until a device-cache flush that started after this call has
    /// completed. Callers must have already `fsync(2)`ed their own file.
    async fn commit(&self) -> Result<(), Error> {
        let round = self.current_round.lock().clone();
        let mut result_rx = round.result_tx.subscribe();
        // Notify strictly after subscribing: the flusher skips rounds
        // with no receivers, so this ordering makes lost wakeups
        // impossible (a permit is stored even while the flusher is busy).
        self.wake.notify_one();
        let result_ref = result_rx
            .wait_for(Option::is_some)
            .await
            .map_err(|_| make_err!(Code::Internal, "Flush coalescer round dropped"))?;
        result_ref
            .clone()
            .unwrap_or_else(|| Err(make_err!(Code::Internal, "Flush round result missing")))
    }

    async fn flush_one_round(&self) {
        let round = self.current_round.lock().clone();
        if round.result_tx.receiver_count() == 0 {
            // Spurious wakeup (e.g. a permit left over from a round that
            // a previous iteration already served).
            return;
        }
        let send_guard = SendOnDrop(Some(round.clone()));

        // Brief accumulation window, only when this round actually has
        // multiple waiters: lets a burst pack more writers into the round
        // before it closes, trading ~3ms of publish latency (about the
        // cost of one device flush) for fewer device flushes. A solo
        // writer on an idle store skips it and pays only its own flush.
        if round.result_tx.receiver_count() > 1 {
            sleep(Duration::from_millis(3)).await;
        }
        // Close the round: writers arriving from here on cannot assume
        // this flush covers them, so they must get a fresh round.
        {
            let mut current = self.current_round.lock();
            if Arc::ptr_eq(&*current, &round) {
                *current = FlushRound::new();
            }
        }
        let sentinel = self.sentinel.clone();
        let full_flush_count = self.full_flush_count.clone();
        let flush_result = spawn_blocking!("filesystem_store_full_flush", move || {
            use std::os::fd::AsRawFd;
            use std::os::unix::fs::FileExt;
            // Keep the sentinel dirty so the flush is never a no-op.
            // Best-effort: a failed write (e.g. ENOSPC on a full CoW
            // volume) must not fail the whole round — the fcntl below is
            // what provides the device-cache drain.
            if let Err(err) = sentinel.write_at(b"f", 0) {
                warn!(?err, "Flush sentinel write failed; issuing flush anyway");
            }
            // Count the actual blocking operation, rather than merely counting
            // rounds scheduled by the async task.
            full_flush_count.fetch_add(1, Ordering::Relaxed);
            loop {
                if unsafe { libc::fcntl(sentinel.as_raw_fd(), libc::F_FULLFSYNC) } != -1 {
                    return Ok(());
                }
                let err = std::io::Error::last_os_error();
                // std's sync_all retries EINTR (cvt_r); match it.
                if err.kind() != std::io::ErrorKind::Interrupted {
                    return Err(Error::from(err).append("F_FULLFSYNC failed in flush coalescer"));
                }
            }
        })
        .await
        .unwrap_or_else(|e| {
            Err(Error::from_std_err(Code::Internal, &e).append("Flush coalescer task failed"))
        });
        send_guard.finish(flush_result);
    }
}

#[cfg(unix)]
async fn prepare_executable_dir(content_path: &str) -> Result<bool, Error> {
    fn is_non_writable_error(err: &std::io::Error) -> bool {
        matches!(
            err.kind(),
            std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem
        )
    }

    let executable_dir = format!("{content_path}{EXECUTABLE_DIR_SUFFIX}");
    let executable_digest_dir = format!("{executable_dir}/{DIGEST_FOLDER_V2}");
    spawn_blocking!("filesystem_store_prepare_executable_dir", move || {
        match std::fs::remove_dir_all(&executable_dir) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            // A read-only cache must remain available for ordinary reads. Do
            // not reuse the directory, though: a surviving executable variant
            // may be stale or torn after an unclean shutdown.
            Err(err) if is_non_writable_error(&err) => return Ok(false),
            Err(err) => {
                return Err(Error::from(err)
                    .append(format!("Failed to clear executable dir {executable_dir}")));
            }
        }

        match std::fs::create_dir_all(&executable_digest_dir) {
            Ok(()) => Ok(true),
            Err(err) if is_non_writable_error(&err) => Ok(false),
            Err(err) => Err(Error::from(err).append(format!(
                "Failed to create executable dir {executable_digest_dir}"
            ))),
        }
    })
    .await
    .err_tip(|| "Failed to join executable-dir preparation task")?
}

impl LenEntry for FileEntryImpl {
    fn inserted_at(&self) -> Option<SystemTime> {
        self.inserted_at
    }

    #[inline]
    fn len(&self) -> u64 {
        self.size_on_disk()
    }

    /// The file's actual length; `len()` is rounded up to whole blocks.
    #[inline]
    fn content_len(&self) -> u64 {
        self.data_size
    }

    fn is_empty(&self) -> bool {
        self.data_size == 0
    }

    // unref() only triggers when an item is removed from the eviction_map. It is possible
    // that another place in code has a reference to `FileEntryImpl` and may later read the
    // file. To support this edge case, we first move the file to a temp file and point
    // target file location to the new temp file. `unref()` should only ever be called once.
    #[inline]
    async fn unref(&self) {
        {
            let encoded_file_path = self.encoded_file_path.read().await;
            if encoded_file_path.path_type == PathType::Temp {
                // We are already a temp file that is now marked for deletion on drop.
                // This is very rare, but most likely the rename into the content path failed.
                warn!(
                    key = ?encoded_file_path.key,
                    "File is already a temp file",
                );
                return;
            }
        }
        let mut encoded_file_path = self.encoded_file_path.write().await;
        if encoded_file_path.path_type == PathType::Temp {
            return;
        }
        let from_path = encoded_file_path.get_file_path();
        let new_key = make_temp_key(&encoded_file_path.key);

        let to_path = to_full_path_from_key(
            &encoded_file_path.shared_context.temp_path,
            &new_key,
            encoded_file_path.generation,
            // Legacy files may survive a failed migration, but only the new
            // temporary directories are guaranteed to exist on this startup.
            Version::V2,
        );

        if let Err(err) = fs::rename(&from_path, &to_path).await {
            // ENOENT from rename is ambiguous: the source may be gone, or
            // a directory component of the destination (the temp dir) may
            // be missing. Confirm the source is genuinely gone before
            // treating it as benign — otherwise a removed temp dir would
            // flip an intact content file to Temp and orphan it on disk.
            let source_gone = err.code == Code::NotFound
                && matches!(
                    fs::metadata(&from_path).await,
                    Err(meta_err) if meta_err.code == Code::NotFound
                );
            if source_gone {
                // The file is already gone — typically another thread's
                // eviction beat us, or the entry never got its file on
                // disk. Benign here, and it dominates log volume under
                // heavy write+evict concurrency, so keep it at `debug`.
                // Mark the entry Temp (as a successful rename would) so a
                // repeat unref is a no-op and drop stops claiming the
                // content path.
                debug!(
                    key = ?encoded_file_path.key,
                    "Failed to rename file (already gone, treating as benign)",
                );
                encoded_file_path.path_type = PathType::Temp;
                encoded_file_path.key = new_key;
                encoded_file_path.version = Version::V2;
            } else {
                // Either a non-ENOENT failure (EACCES, EXDEV, EBUSY, …) or
                // ENOENT with the source still present (missing temp dir).
                // The content file is intact; leave the entry as Content.
                warn!(
                    key = ?encoded_file_path.key,
                    ?from_path,
                    ?to_path,
                    ?err,
                    "Failed to rename file",
                );
            }
        } else {
            debug!(
                key = ?encoded_file_path.key,
                ?from_path,
                ?to_path,
                "Renamed file (unref)",
            );
            encoded_file_path.path_type = PathType::Temp;
            encoded_file_path.key = new_key;
            encoded_file_path.version = Version::V2;
        }
    }
}

#[inline]
fn digest_from_filename(file_name: &str) -> Result<DigestInfo, Error> {
    let (hash, size) = file_name.split_once('-').err_tip(|| "")?;
    let size = size.parse::<i64>()?;
    DigestInfo::try_new(hash, size)
}

fn key_from_file_v1(file_name: &str, file_type: FileType) -> Result<StoreKey<'_>, Error> {
    match file_type {
        FileType::String => Ok(StoreKey::new_str(file_name)),
        FileType::Digest => digest_from_filename(file_name).map(StoreKey::Digest),
    }
}

pub fn key_and_generation_from_file_v2(
    file_name: &str,
    file_type: FileType,
) -> Result<(StoreKey<'_>, Generation), Error> {
    let (key, generation) = file_name.rsplit_once('-').err_tip(|| "")?;
    let generation = Generation::new(generation.parse::<u64>()?);

    let key = match file_type {
        FileType::String => StoreKey::new_str(key),
        FileType::Digest => digest_from_filename(key).map(StoreKey::Digest)?,
    };

    Ok((key, generation))
}

/// Stores with at most this many resident files finish startup scanning
/// synchronously before returning; larger stores become ready immediately via
/// persisted-index hydration or a background directory scan.
pub const DEFAULT_EAGER_SCAN_MAX_ENTRIES: usize = 4_096;
const COLD_SCAN_READDIR_CHUNK: usize = 16_384;
const COLD_SCAN_STAT_WORKERS: usize = 4;
const DISCOVERED_INSERT_BATCH: usize = 1_024;
const COLD_SCAN_MAX_ATTEMPTS: u32 = 5;
const COLD_SCAN_RETRY_BASE: Duration = Duration::from_millis(50);

type FsEvictingMap<'a, Fe> =
    EvictingMap<StoreKeyBorrow, StoreKey<'a>, Arc<Fe>, SystemTime, RemoveCallbackHolder>;

#[derive(Debug)]
struct ColdScanTracker {
    active: AtomicBool,
    completed: AtomicBool,
    /// Tracks keys written (`generation`) or deleted (the next generation at
    /// removal time) while a cold background directory scan is still running so
    /// older pre-restart files on disk can never resurrect a deleted or replaced key.
    superseded: parking_lot::Mutex<Option<HashMap<StoreKey<'static>, u64>>>,
    /// Wakes waiters after each inserted readdir chunk and when the scan finishes
    /// so lookups share the scan instead of walking the directory themselves.
    progress: Notify,
}

impl ColdScanTracker {
    fn new(is_active: bool) -> Self {
        Self {
            active: AtomicBool::new(is_active),
            completed: AtomicBool::new(!is_active),
            superseded: parking_lot::Mutex::new(is_active.then(HashMap::new)),
            progress: Notify::new(),
        }
    }

    #[inline]
    fn record_superseded(&self, key: &StoreKey<'_>, generation: u64) {
        if !self.active.load(Ordering::Acquire) {
            return;
        }
        let mut guard = self.superseded.lock();
        if let Some(map) = guard.as_mut() {
            let entry = map.entry(key.borrow().into_owned()).or_insert(0);
            *entry = cmp::max(*entry, generation);
        }
    }

    /// A live upload published `generation`. If a concurrent `remove()` raised
    /// the tombstone above that, lower it so a later scan chunk cannot retire
    /// the file `emplace_file` just accepted.
    fn accept_generation(&self, key: &StoreKey<'_>, generation: u64) {
        if !self.active.load(Ordering::Acquire) {
            return;
        }
        let mut guard = self.superseded.lock();
        let Some(map) = guard.as_mut() else {
            return;
        };
        let owned = key.borrow().into_owned();
        if let Some(tombstone) = map.get_mut(&owned)
            && *tombstone > generation
        {
            *tombstone = generation;
        }
    }

    fn superseded_generation(&self, key: &StoreKey<'static>) -> Option<u64> {
        if !self.active.load(Ordering::Acquire) {
            return None;
        }
        self.superseded
            .lock()
            .as_ref()
            .and_then(|map| map.get(key).copied())
    }

    fn finish(&self, completed_all: bool) {
        *self.superseded.lock() = None;
        if completed_all {
            self.completed.store(true, Ordering::Release);
        }
        self.active.store(false, Ordering::Release);
        self.progress.notify_waiters();
    }

    fn notify_progress(&self) {
        self.progress.notify_waiters();
    }
}

#[derive(Debug)]
struct TestBarrier {
    hold: watch::Sender<bool>,
    waiting: watch::Sender<bool>,
}

impl TestBarrier {
    fn new() -> Self {
        let (hold, _) = watch::channel(false);
        let (waiting, _) = watch::channel(false);
        Self { hold, waiting }
    }

    fn hold(&self) {
        self.hold.send_replace(true);
    }

    fn release(&self) {
        self.hold.send_replace(false);
    }

    async fn pulse(&self) {
        self.hold.send_replace(false);
        let mut rx = self.waiting.subscribe();
        drop(rx.wait_for(|waiting| !*waiting).await);
        self.hold.send_replace(true);
    }

    async fn wait_if_held(&self) {
        let mut rx = self.hold.subscribe();
        if !*rx.borrow() {
            return;
        }
        self.waiting.send_replace(true);
        drop(rx.wait_for(|held| !*held).await);
        self.waiting.send_replace(false);
    }

    async fn wait_until_waiting(&self) {
        let mut rx = self.waiting.subscribe();
        drop(rx.wait_for(|waiting| *waiting).await);
    }
}

#[derive(Debug)]
struct BlockingBarrierState {
    held: bool,
    waiting_count: usize,
}

#[derive(Debug)]
struct BlockingTestBarrier {
    held_fast: AtomicBool,
    state: std::sync::Mutex<BlockingBarrierState>,
    cvar: std::sync::Condvar,
    waiting: watch::Sender<usize>,
}

impl BlockingTestBarrier {
    fn new() -> Self {
        let (waiting, _) = watch::channel(0);
        Self {
            held_fast: AtomicBool::new(false),
            state: std::sync::Mutex::new(BlockingBarrierState {
                held: false,
                waiting_count: 0,
            }),
            cvar: std::sync::Condvar::new(),
            waiting,
        }
    }

    fn hold(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.held = true;
        self.held_fast.store(true, Ordering::Release);
    }

    fn release(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.held = false;
        self.held_fast.store(false, Ordering::Release);
        self.cvar.notify_all();
    }

    fn wait_if_held_blocking(&self) {
        if !self.held_fast.load(Ordering::Acquire) {
            return;
        }
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !guard.held {
            return;
        }
        guard.waiting_count += 1;
        self.waiting.send_replace(guard.waiting_count);
        while guard.held {
            guard = self
                .cvar
                .wait(guard)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        guard.waiting_count -= 1;
        self.waiting.send_replace(guard.waiting_count);
    }

    async fn wait_until_waiting(&self) {
        let mut rx = self.waiting.subscribe();
        drop(rx.wait_for(|count| *count > 0).await);
    }
}

/// Test-only barriers and knobs for deterministic startup interleavings.
/// Production construction uses [`FilesystemStoreTestHooks::default`].
#[derive(Clone, Debug)]
pub struct FilesystemStoreTestHooks {
    cold_scan_before_readdir: Arc<TestBarrier>,
    cold_scan_before_insert: Arc<TestBarrier>,
    cold_scan_after_insert: Arc<TestBarrier>,
    emplace_after_rename: Arc<TestBarrier>,
    observe_cold_scan: Arc<AtomicBool>,
    reopen_cold_scan_dir: Arc<AtomicBool>,
    cold_scan_observed: Arc<parking_lot::Mutex<Vec<(StoreKey<'static>, u64)>>>,
    cold_scan_skipped_live: Arc<parking_lot::Mutex<Vec<(StoreKey<'static>, u64)>>>,
    hydration_after_prepare: Arc<TestBarrier>,
    persist_after_snapshot: Arc<TestBarrier>,
    persist_before_live: Arc<TestBarrier>,
    persist_after_live: Arc<TestBarrier>,
    unlink_finished: Arc<TestBarrier>,
    unlink_before_lock: Arc<TestBarrier>,
    persist_after_freeze: Arc<TestBarrier>,
    readdir_chunk: Arc<AtomicU64>,
    hydration_insert_chunk: Arc<AtomicU64>,
    fail_cold_scan_readdir: Arc<AtomicU64>,
    executable_variant_before_resolve: Arc<TestBarrier>,
    executable_variant_after_copy: Arc<BlockingTestBarrier>,
    fail_executable_variant_after_copy: Arc<AtomicU64>,
    executable_lock_entering: Arc<AtomicU64>,
    executable_lock_acquired: Arc<AtomicU64>,
    executable_variant_copies: Arc<AtomicU64>,
}

impl Default for FilesystemStoreTestHooks {
    fn default() -> Self {
        Self {
            cold_scan_before_readdir: Arc::new(TestBarrier::new()),
            cold_scan_before_insert: Arc::new(TestBarrier::new()),
            cold_scan_after_insert: Arc::new(TestBarrier::new()),
            emplace_after_rename: Arc::new(TestBarrier::new()),
            observe_cold_scan: Arc::new(AtomicBool::new(false)),
            reopen_cold_scan_dir: Arc::new(AtomicBool::new(false)),
            cold_scan_observed: Arc::new(parking_lot::Mutex::new(Vec::new())),
            cold_scan_skipped_live: Arc::new(parking_lot::Mutex::new(Vec::new())),
            hydration_after_prepare: Arc::new(TestBarrier::new()),
            persist_after_snapshot: Arc::new(TestBarrier::new()),
            persist_before_live: Arc::new(TestBarrier::new()),
            persist_after_live: Arc::new(TestBarrier::new()),
            unlink_finished: Arc::new(TestBarrier::new()),
            unlink_before_lock: Arc::new(TestBarrier::new()),
            persist_after_freeze: Arc::new(TestBarrier::new()),
            readdir_chunk: Arc::new(AtomicU64::new(0)),
            hydration_insert_chunk: Arc::new(AtomicU64::new(0)),
            fail_cold_scan_readdir: Arc::new(AtomicU64::new(0)),
            executable_variant_before_resolve: Arc::new(TestBarrier::new()),
            executable_variant_after_copy: Arc::new(BlockingTestBarrier::new()),
            fail_executable_variant_after_copy: Arc::new(AtomicU64::new(0)),
            executable_lock_entering: Arc::new(AtomicU64::new(0)),
            executable_lock_acquired: Arc::new(AtomicU64::new(0)),
            executable_variant_copies: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl FilesystemStoreTestHooks {
    pub fn hold_persist_before_live(&self) {
        self.persist_before_live.hold();
    }
    pub fn release_persist_before_live(&self) {
        self.persist_before_live.release();
    }
    pub async fn wait_until_persist_before_live_paused(&self) {
        self.persist_before_live.wait_until_waiting().await;
    }

    pub fn hold_unlink_finished(&self) {
        self.unlink_finished.hold();
    }
    pub fn release_unlink_finished(&self) {
        self.unlink_finished.release();
    }
    pub async fn wait_until_unlink_finished_paused(&self) {
        self.unlink_finished.wait_until_waiting().await;
    }

    pub fn hold_unlink_before_lock(&self) {
        self.unlink_before_lock.hold();
    }
    pub fn release_unlink_before_lock(&self) {
        self.unlink_before_lock.release();
    }
    pub async fn wait_until_unlink_before_lock_paused(&self) {
        self.unlink_before_lock.wait_until_waiting().await;
    }

    pub fn hold_persist_after_live(&self) {
        self.persist_after_live.hold();
    }
    pub fn release_persist_after_live(&self) {
        self.persist_after_live.release();
    }
    pub async fn wait_until_persist_after_live_paused(&self) {
        self.persist_after_live.wait_until_waiting().await;
    }

    pub fn hold_persist_after_snapshot(&self) {
        self.persist_after_snapshot.hold();
    }
    pub fn release_persist_after_snapshot(&self) {
        self.persist_after_snapshot.release();
    }
    pub async fn wait_until_persist_after_snapshot_paused(&self) {
        self.persist_after_snapshot.wait_until_waiting().await;
    }

    pub fn hold_cold_scan_before_readdir(&self) {
        self.cold_scan_before_readdir.hold();
    }

    pub fn release_cold_scan(&self) {
        self.cold_scan_before_readdir.release();
    }

    pub async fn wait_until_cold_scan_paused(&self) {
        self.cold_scan_before_readdir.wait_until_waiting().await;
    }

    pub fn hold_emplace_after_rename(&self) {
        self.emplace_after_rename.hold();
    }

    pub fn release_emplace_after_rename(&self) {
        self.emplace_after_rename.release();
    }

    pub async fn wait_until_emplace_after_rename_paused(&self) {
        self.emplace_after_rename.wait_until_waiting().await;
    }

    pub fn hold_hydration_after_prepare(&self) {
        self.hydration_after_prepare.hold();
    }

    pub fn release_hydration_after_prepare(&self) {
        self.hydration_after_prepare.release();
    }

    pub async fn pulse_hydration_after_prepare(&self) {
        self.hydration_after_prepare.pulse().await;
    }

    pub async fn wait_until_hydration_after_prepare_paused(&self) {
        self.hydration_after_prepare.wait_until_waiting().await;
    }

    pub fn hold_persist_after_freeze(&self) {
        self.persist_after_freeze.hold();
    }

    pub fn release_persist_after_freeze(&self) {
        self.persist_after_freeze.release();
    }

    pub async fn wait_until_persist_after_freeze_paused(&self) {
        self.persist_after_freeze.wait_until_waiting().await;
    }

    pub fn set_cold_scan_readdir_chunk(&self, chunk: u64) {
        self.readdir_chunk.store(chunk, Ordering::Release);
    }

    pub fn hold_cold_scan_before_insert(&self) {
        self.cold_scan_before_insert.hold();
    }

    pub fn release_cold_scan_before_insert(&self) {
        self.cold_scan_before_insert.release();
    }

    pub async fn wait_until_cold_scan_before_insert_paused(&self) {
        self.cold_scan_before_insert.wait_until_waiting().await;
    }

    pub fn hold_cold_scan_after_insert(&self) {
        self.cold_scan_after_insert.hold();
    }

    pub fn release_cold_scan_after_insert(&self) {
        self.cold_scan_after_insert.release();
    }

    pub async fn wait_until_cold_scan_after_insert_paused(&self) {
        self.cold_scan_after_insert.wait_until_waiting().await;
    }

    pub fn capture_cold_scan_observations(&self) {
        self.observe_cold_scan.store(true, Ordering::Release);
    }

    /// After the next `hold_cold_scan_before_readdir` resume, replace the
    /// current directory iterator with a fresh `read_dir`. Use this when a
    /// test publishes a file while the scan is paused so discovery does not
    /// depend on an already-consumed iterator yielding a rename.
    pub fn reopen_cold_scan_dir_on_resume(&self) {
        self.reopen_cold_scan_dir.store(true, Ordering::Release);
    }

    fn consume_reopen_cold_scan_dir(&self) -> bool {
        self.reopen_cold_scan_dir.swap(false, Ordering::AcqRel)
    }

    pub fn cold_scan_observed(&self, key: &StoreKey<'_>, generation: u64) -> bool {
        self.cold_scan_observed
            .lock()
            .iter()
            .any(|(observed_key, observed_gen)| observed_key == key && *observed_gen == generation)
    }

    pub fn cold_scan_observed_entries(&self) -> Vec<(StoreKey<'static>, u64)> {
        self.cold_scan_observed.lock().clone()
    }

    pub fn cold_scan_skipped_live(&self, key: &StoreKey<'_>, generation: u64) -> bool {
        self.cold_scan_skipped_live
            .lock()
            .iter()
            .any(|(observed_key, observed_gen)| observed_key == key && *observed_gen == generation)
    }

    fn note_cold_scan_observed(&self, key: &StoreKey<'static>, generation: u64) {
        if !self.observe_cold_scan.load(Ordering::Acquire) {
            return;
        }
        self.cold_scan_observed
            .lock()
            .push((key.clone(), generation));
    }

    fn note_cold_scan_skipped_live(&self, key: &StoreKey<'static>, generation: u64) {
        if !self.observe_cold_scan.load(Ordering::Acquire) {
            return;
        }
        self.cold_scan_skipped_live
            .lock()
            .push((key.clone(), generation));
    }

    pub fn set_hydration_insert_chunk(&self, chunk: u64) {
        self.hydration_insert_chunk.store(chunk, Ordering::Release);
    }

    pub fn fail_next_cold_scan_readdirs(&self, count: u64) {
        self.fail_cold_scan_readdir.store(count, Ordering::Release);
    }

    pub fn hold_executable_variant_before_resolve(&self) {
        self.executable_variant_before_resolve.hold();
    }

    pub fn release_executable_variant_before_resolve(&self) {
        self.executable_variant_before_resolve.release();
    }

    pub async fn wait_until_executable_variant_before_resolve_paused(&self) {
        self.executable_variant_before_resolve
            .wait_until_waiting()
            .await;
    }

    pub fn hold_executable_variant_after_copy(&self) {
        self.executable_variant_after_copy.hold();
    }

    pub fn release_executable_variant_after_copy(&self) {
        self.executable_variant_after_copy.release();
    }

    pub async fn wait_until_executable_variant_after_copy_paused(&self) {
        self.executable_variant_after_copy
            .wait_until_waiting()
            .await;
    }

    pub fn fail_next_executable_variant_copies(&self, count: u64) {
        self.fail_executable_variant_after_copy
            .store(count, Ordering::Release);
    }

    pub fn executable_lock_entering_count(&self) -> u64 {
        self.executable_lock_entering.load(Ordering::Acquire)
    }

    pub fn executable_lock_acquired_count(&self) -> u64 {
        self.executable_lock_acquired.load(Ordering::Acquire)
    }

    pub fn executable_variant_copy_count(&self) -> u64 {
        self.executable_variant_copies.load(Ordering::Acquire)
    }

    #[cfg(unix)]
    fn note_executable_lock_entering(&self) {
        self.executable_lock_entering.fetch_add(1, Ordering::AcqRel);
    }

    #[cfg(unix)]
    fn note_executable_lock_acquired(&self) {
        self.executable_lock_acquired.fetch_add(1, Ordering::AcqRel);
    }

    #[cfg(unix)]
    fn note_executable_variant_copy(&self) {
        self.executable_variant_copies
            .fetch_add(1, Ordering::AcqRel);
    }

    #[cfg(unix)]
    fn consume_executable_variant_after_copy_failure(&self) -> bool {
        let mut remaining = self
            .fail_executable_variant_after_copy
            .load(Ordering::Acquire);
        while remaining > 0 {
            match self.fail_executable_variant_after_copy.compare_exchange(
                remaining,
                remaining - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(current) => remaining = current,
            }
        }
        false
    }

    fn cold_scan_readdir_chunk(&self) -> usize {
        let n = self.readdir_chunk.load(Ordering::Acquire);
        if n == 0 {
            COLD_SCAN_READDIR_CHUNK
        } else {
            usize::try_from(n).unwrap_or(COLD_SCAN_READDIR_CHUNK)
        }
    }

    fn hydration_insert_chunk(&self) -> usize {
        let n = self.hydration_insert_chunk.load(Ordering::Acquire);
        if n == 0 {
            DISCOVERED_INSERT_BATCH
        } else {
            usize::try_from(n).unwrap_or(DISCOVERED_INSERT_BATCH)
        }
    }

    fn consume_cold_scan_readdir_failure(&self) -> bool {
        let mut remaining = self.fail_cold_scan_readdir.load(Ordering::Acquire);
        while remaining > 0 {
            match self.fail_cold_scan_readdir.compare_exchange(
                remaining,
                remaining - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(current) => remaining = current,
            }
        }
        false
    }
}

#[derive(Debug)]
struct ParsedDiskFile {
    file_name: String,
    key: StoreKey<'static>,
    generation: Generation,
    version: Version,
    data_size: u64,
    atime: SystemTime,
    mtime: Option<SystemTime>,
}

struct OpenScanDir {
    read_dir: std::fs::ReadDir,
    path_root: String,
    file_type: FileType,
    version: Version,
}

enum StartupPlan {
    Complete {
        next_generation: Generation,
    },
    BackgroundHydrate {
        next_generation: Generation,
        snapshot: Arc<PersistedSnapshot>,
    },
    BackgroundColdScan {
        next_generation: Generation,
        watermark_ceiling: u64,
        open_dirs: Vec<OpenScanDir>,
        initial_entries: usize,
    },
}

fn compare_discovered_generations<Fe: FileEntry>(
    present: &Arc<Fe>,
    candidate: &Arc<Fe>,
) -> (bool, bool) {
    match present.generation().cmp(&candidate.generation()) {
        cmp::Ordering::Less => (true, false),
        cmp::Ordering::Greater => (false, true),
        cmp::Ordering::Equal => (false, false),
    }
}

fn seconds_since_anchor_from_atime(
    file_name: &str,
    atime: SystemTime,
    anchor_time: &SystemTime,
) -> i32 {
    let time_since_anchor = if let Ok(d) = anchor_time.duration_since(atime) {
        d
    } else {
        warn!(
            %file_name,
            atime = %humantime::format_rfc3339(atime),
            anchor_time = %humantime::format_rfc3339(*anchor_time),
            "File access time newer than FilesystemStore start time",
        );
        Duration::ZERO
    };
    -i32::try_from(time_since_anchor.as_secs()).unwrap_or(i32::MAX)
}

#[expect(clippy::too_many_arguments)]
fn make_discovered_entry<Fe: FileEntry>(
    key: StoreKey<'static>,
    generation: Generation,
    version: Version,
    data_size: u64,
    block_size: u64,
    mtime: Option<SystemTime>,
    seconds_since_anchor: i32,
    shared_context: &Arc<SharedContext>,
) -> (StoreKeyBorrow, Arc<Fe>, i32) {
    let mut entry = Fe::create(
        data_size,
        block_size,
        generation,
        RwLock::new(EncodedFilePath {
            shared_context: shared_context.clone(),
            path_type: PathType::Content,
            key: key.clone(),
            generation,
            version,
        }),
    );
    entry.set_inserted_at(mtime);
    (key.into(), Arc::new(entry), seconds_since_anchor)
}

fn is_known_subdir_name(name: &str) -> bool {
    matches!(
        name,
        STR_FOLDER_V2 | DIGEST_FOLDER_V2 | STR_FOLDER_V1 | DIGEST_FOLDER_V1
    )
}

fn dirent_ino(entry: &std::fs::DirEntry) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirEntryExt;
        entry.ino()
    }
    #[cfg(not(unix))]
    {
        let _ = entry;
        0
    }
}

fn read_dir_chunk_sync(
    read_dir: &mut std::fs::ReadDir,
    limit: usize,
) -> Result<Vec<(String, u64)>, std::io::Error> {
    let mut out = Vec::with_capacity(limit.min(4_096));
    while out.len() < limit {
        let Some(next) = read_dir.next() else {
            break;
        };
        let entry = next?;
        let Ok(file_name) = entry.file_name().into_string() else {
            warn!(
                file_name = ?entry.file_name(),
                "Skipping non-UTF8 filename in filesystem store"
            );
            continue;
        };
        if is_known_subdir_name(&file_name) && entry.file_type().map_or(true, |ft| ft.is_dir()) {
            continue;
        }
        out.push((file_name, dirent_ino(&entry)));
    }
    Ok(out)
}

async fn stat_and_parse_entries(
    path_root: String,
    file_type: FileType,
    version: Version,
    mut raw_entries: Vec<(String, u64)>,
    allow_unlink_invalid: bool,
) -> Result<(Vec<ParsedDiskFile>, u64), Error> {
    if raw_entries.is_empty() {
        return Ok((Vec::new(), 0));
    }
    // Sort by inode number so `symlink_metadata` visits adjacent ext4 inode-table blocks.
    raw_entries.sort_unstable_by_key(|(_, ino)| *ino);

    let worker_count = if raw_entries.len() >= 1_024 {
        COLD_SCAN_STAT_WORKERS
    } else {
        1
    };
    let chunk_size = raw_entries.len().div_ceil(worker_count);
    let mut chunks = Vec::with_capacity(worker_count);
    let mut iter = raw_entries.into_iter();
    for _ in 0..worker_count {
        let chunk: Vec<(String, u64)> = iter.by_ref().take(chunk_size).collect();
        if !chunk.is_empty() {
            chunks.push(chunk);
        }
    }

    let mut tasks = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let root = path_root.clone();
        tasks.push(spawn_blocking!(
            "filesystem_store_stat_chunk",
            move || -> Result<(Vec<ParsedDiskFile>, u64), Error> {
                let mut parsed = Vec::with_capacity(chunk.len());
                let mut max_gen = 0_u64;
                for (file_name, _) in chunk {
                    let full_path = format!("{root}/{file_name}");
                    let metadata = match std::fs::symlink_metadata(&full_path) {
                        Ok(meta) => meta,
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(err) => {
                            return Err(Error::from(err)
                                .append("Failed to get metadata in filesystem store"));
                        }
                    };
                    let is_file = metadata.is_file() || !is_known_subdir_name(&file_name);
                    if !is_file {
                        continue;
                    }
                    let parsed_key = match version {
                        Version::Flat | Version::V1 => key_from_file_v1(&file_name, file_type)
                            .map(|k| (k.into_owned(), Generation::new(0))),
                        Version::V2 => key_and_generation_from_file_v2(&file_name, file_type)
                            .map(|(k, g)| (k.into_owned(), g)),
                    };
                    match parsed_key {
                        Ok((key, generation)) => {
                            max_gen = cmp::max(max_gen, generation.inner());
                            let atime = metadata
                                .accessed()
                                .or_else(|_| metadata.modified())
                                .unwrap_or(SystemTime::UNIX_EPOCH);
                            let mtime = metadata.modified().ok();
                            parsed.push(ParsedDiskFile {
                                file_name,
                                key,
                                generation,
                                version,
                                data_size: metadata.len(),
                                atime,
                                mtime,
                            });
                        }
                        Err(err) => {
                            warn!(?file_name, ?err, "Failed to add file to eviction cache");
                            if allow_unlink_invalid {
                                drop(std::fs::remove_file(&full_path));
                            }
                        }
                    }
                }
                Ok((parsed, max_gen))
            }
        ));
    }

    let results = join_all(tasks).await;
    let mut all_parsed = Vec::new();
    let mut max_gen = 0_u64;
    for joined in results {
        let (part, part_max) = joined.err_tip(|| "Failed joining filesystem metadata worker")??;
        max_gen = cmp::max(max_gen, part_max);
        all_parsed.extend(part);
    }
    Ok((all_parsed, max_gen))
}

async fn migrate_legacy_caches(
    content_path: &str,
    rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
) -> Result<(), Error> {
    let root = content_path.to_string();
    spawn_blocking!(
        "filesystem_store_migrate_legacy",
        move || -> Result<(), Error> {
            let migrate_file = |from_file: &OsStr, to_file: &OsStr| {
                if let Err(err) = rename_fn(from_file, to_file) {
                    warn!(?from_file, ?to_file, ?err, "Failed to migrate file");
                } else {
                    debug!(?from_file, ?to_file, "Migrated file");
                }
            };

            // 1. Flat top-level files -> d2/<name>-0
            match std::fs::read_dir(&root) {
                Ok(entries) => {
                    let to_path = format!("{root}/{DIGEST_FOLDER_V2}");
                    for entry in entries {
                        let entry = entry?;
                        let Ok(file_name) = entry.file_name().into_string() else {
                            continue;
                        };
                        if is_known_subdir_name(&file_name)
                            && entry.file_type().map_or(true, |ft| ft.is_dir())
                        {
                            continue;
                        }
                        let meta = match entry.metadata() {
                            Ok(meta) => meta,
                            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                            Err(err) => return Err(Error::from(err)),
                        };
                        if meta.is_file() || !is_known_subdir_name(&file_name) {
                            migrate_file(
                                &OsString::from(format!("{root}/{file_name}")),
                                &OsString::from(format!("{to_path}/{file_name}-0")),
                            );
                        }
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(Error::from(err).append(
                        "Failed opening content directory for iterating in filesystem store",
                    ));
                }
            }

            // 2. V1 folders (d, s) -> V2 folders (d2, s2)
            for (legacy_folder, folder) in [
                (DIGEST_FOLDER_V1, DIGEST_FOLDER_V2),
                (STR_FOLDER_V1, STR_FOLDER_V2),
            ] {
                let from_path = format!("{root}/{legacy_folder}");
                let to_path = format!("{root}/{folder}");
                match std::fs::read_dir(&from_path) {
                    Ok(entries) => {
                        for entry in entries {
                            let entry = entry?;
                            let Ok(file_name) = entry.file_name().into_string() else {
                                continue;
                            };
                            let meta = match entry.metadata() {
                                Ok(meta) => meta,
                                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                                Err(err) => return Err(Error::from(err)),
                            };
                            if meta.is_file() || !is_known_subdir_name(&file_name) {
                                migrate_file(
                                    &OsString::from(format!("{from_path}/{file_name}")),
                                    &OsString::from(format!("{to_path}/{file_name}-0")),
                                );
                            }
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => {
                        return Err(Error::from(err).append(
                            "Failed opening legacy content directory in filesystem store",
                        ));
                    }
                }
            }
            Ok(())
        }
    )
    .await
    .err_tip(|| "Failed joining legacy cache migration task")?
}

async fn prune_temp_path(temp_path: &str) -> Result<(), Error> {
    let root = temp_path.to_string();
    spawn_blocking!("filesystem_store_prune_temp", move || -> Result<(), Error> {
        for folder in [
            STR_FOLDER_V2,
            DIGEST_FOLDER_V2,
            STR_FOLDER_V1,
            DIGEST_FOLDER_V1,
        ] {
            let dir = format!("{root}/{folder}");
            let entries = match std::fs::read_dir(&dir) {
                Ok(entries) => entries,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => {
                    return Err(Error::from(err).append(
                        "Failed opening temp directory to prune partial downloads in filesystem store",
                    ));
                }
            };
            for entry in entries {
                let path = entry?.path();
                if let Err(err) = std::fs::remove_file(&path)
                    && err.kind() != std::io::ErrorKind::NotFound
                {
                    warn!(?path, ?err, "Failed to delete file");
                }
            }
        }
        Ok(())
    })
    .await
    .err_tip(|| "Failed joining temp directory prune task")?
}

fn slot_to_discovered_entry<Fe: FileEntry>(
    snapshot: &PersistedSnapshot,
    slot: HydrationSlot,
    block_size: u64,
    shared_context: &Arc<SharedContext>,
) -> (StoreKeyBorrow, Arc<Fe>, i32) {
    match slot {
        HydrationSlot::Digest(idx) => {
            let rec = &snapshot.digest_records[idx];
            let key = digest_key_from_record(rec);
            let version = version_from_u8(rec.version).unwrap_or(Version::V2);
            let secs = snapshot.seconds_since_anchor(rec.last_access_unix_s);
            let mtime = unix_secs_to_system_time(rec.inserted_at_unix_s);
            make_discovered_entry(
                key,
                Generation::new(rec.generation),
                version,
                rec.data_size,
                block_size,
                mtime,
                secs,
                shared_context,
            )
        }
        HydrationSlot::String(idx) => {
            let rec = &snapshot.string_records[idx];
            let key = StoreKey::new_str(&rec.key).into_owned();
            let version = version_from_u8(rec.version).unwrap_or(Version::V2);
            let secs = snapshot.seconds_since_anchor(rec.last_access_unix_s);
            let mtime = unix_secs_to_system_time(rec.inserted_at_unix_s);
            make_discovered_entry(
                key,
                Generation::new(rec.generation),
                version,
                rec.data_size,
                block_size,
                mtime,
                secs,
                shared_context,
            )
        }
    }
}

type ProbedFolderBatch = (String, FileType, Version, Vec<(String, u64)>);

enum EitherBg {
    Hydrate(Arc<PersistedSnapshot>),
    ColdScan(Vec<OpenScanDir>, usize),
}

#[expect(clippy::too_many_arguments)]
async fn plan_store_startup<Fe: FileEntry>(
    evicting_map: &FsEvictingMap<'_, Fe>,
    anchor_time: &SystemTime,
    shared_context: &Arc<SharedContext>,
    block_size: u64,
    rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    migrate: bool,
    temp_dirs_writable: bool,
    eager_scan_max_entries: usize,
    loaded_persisted: Option<LoadedPersistedIndex>,
) -> Result<StartupPlan, Error> {
    if let Some(persisted) = loaded_persisted {
        let total = persisted.total_entries();
        let next_generation = persisted.next_generation;
        let snapshot = Arc::new(persisted.into_snapshot());
        if total <= eager_scan_max_entries {
            let order = snapshot.hydration_order();
            let batch: Vec<_> = order
                .into_iter()
                .map(|slot| slot_to_discovered_entry(&snapshot, slot, block_size, shared_context))
                .collect();
            evicting_map
                .insert_discovered_batch(batch, compare_discovered_generations, true, true)
                .await;
            return Ok(StartupPlan::Complete { next_generation });
        }
        return Ok(StartupPlan::BackgroundHydrate {
            next_generation,
            snapshot,
        });
    }

    if migrate {
        migrate_legacy_caches(&shared_context.content_path, rename_fn).await?;
    }

    let mut max_generation = 0_u64;

    // Legacy locations (`Flat`, `d`, `s`) are empty on migrated stores; load them eagerly.
    for (folder, file_type, version) in [
        ("", FileType::Digest, Version::Flat),
        (DIGEST_FOLDER_V1, FileType::Digest, Version::V1),
        (STR_FOLDER_V1, FileType::String, Version::V1),
    ] {
        let path_root = if folder.is_empty() {
            shared_context.content_path.clone()
        } else {
            format!("{}/{folder}", shared_context.content_path)
        };
        let dir_to_open = path_root.clone();
        let raw_entries = spawn_blocking!(
            "filesystem_store_read_legacy_dir",
            move || -> Result<Vec<(String, u64)>, Error> {
                let mut rd = match std::fs::read_dir(&dir_to_open) {
                    Ok(rd) => rd,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        return Ok(Vec::new());
                    }
                    Err(err) => {
                        return Err(Error::from(err).append(
                            "Failed opening content directory for iterating in filesystem store",
                        ));
                    }
                };
                read_dir_chunk_sync(&mut rd, usize::MAX).map_err(Error::from)
            }
        )
        .await
        .err_tip(|| "Failed joining legacy dir read")??;

        let (parsed, folder_max) =
            stat_and_parse_entries(path_root, file_type, version, raw_entries, true).await?;
        max_generation = cmp::max(max_generation, folder_max);
        if !parsed.is_empty() {
            let batch: Vec<_> = parsed
                .into_iter()
                .map(|p| {
                    let secs = seconds_since_anchor_from_atime(&p.file_name, p.atime, anchor_time);
                    make_discovered_entry(
                        p.key,
                        p.generation,
                        p.version,
                        p.data_size,
                        block_size,
                        p.mtime,
                        secs,
                        shared_context,
                    )
                })
                .collect();
            evicting_map
                .insert_discovered_batch(batch, compare_discovered_generations, false, true)
                .await;
        }
    }

    // Probe V2 folders (`s2`, `d2`) up to `eager_scan_max_entries`.
    let content_root = shared_context.content_path.clone();
    let (probed_batches, open_dirs) = spawn_blocking!(
        "filesystem_store_probe_v2_dirs",
        move || -> Result<(Vec<ProbedFolderBatch>, Vec<OpenScanDir>), Error> {
            let mut remaining_budget = eager_scan_max_entries;
            let mut overflowed = false;
            let mut probed = Vec::new();
            let mut unfinished = Vec::new();

            for (folder, file_type, version) in [
                (STR_FOLDER_V2, FileType::String, Version::V2),
                (DIGEST_FOLDER_V2, FileType::Digest, Version::V2),
            ] {
                let path_root = format!("{content_root}/{folder}");
                let mut rd = match std::fs::read_dir(&path_root) {
                    Ok(rd) => rd,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => {
                        return Err(Error::from(err).append(
                            "Failed opening content directory for iterating in filesystem store",
                        ));
                    }
                };
                if overflowed {
                    unfinished.push(OpenScanDir {
                        read_dir: rd,
                        path_root,
                        file_type,
                        version,
                    });
                    continue;
                }
                // Read up to `remaining_budget + 1` to detect whether more entries remain.
                let read_cap = remaining_budget.saturating_add(1);
                let chunk = read_dir_chunk_sync(&mut rd, read_cap).map_err(Error::from)?;
                if chunk.len() > remaining_budget {
                    overflowed = true;
                    remaining_budget = 0;
                    probed.push((path_root.clone(), file_type, version, chunk));
                    unfinished.push(OpenScanDir {
                        read_dir: rd,
                        path_root,
                        file_type,
                        version,
                    });
                } else {
                    remaining_budget -= chunk.len();
                    if !chunk.is_empty() {
                        probed.push((path_root, file_type, version, chunk));
                    }
                }
            }
            Ok((probed, unfinished))
        }
    )
    .await
    .err_tip(|| "Failed joining V2 probe task")??;

    let is_eager_complete = open_dirs.is_empty();
    let mut initial_entries = 0_usize;

    for (path_root, file_type, version, raw_entries) in probed_batches {
        let (mut parsed, folder_max) =
            stat_and_parse_entries(path_root, file_type, version, raw_entries, true).await?;
        max_generation = cmp::max(max_generation, folder_max);
        initial_entries += parsed.len();

        if is_eager_complete {
            // Match upstream eager startup: load older generations first so a
            // newer generation is never evicted before an older file for the
            // same key is visited.
            parsed.sort_unstable_by_key(|p| p.generation);
            let batch: Vec<_> = parsed
                .into_iter()
                .map(|p| {
                    let secs = seconds_since_anchor_from_atime(&p.file_name, p.atime, anchor_time);
                    make_discovered_entry(
                        p.key,
                        p.generation,
                        p.version,
                        p.data_size,
                        block_size,
                        p.mtime,
                        secs,
                        shared_context,
                    )
                })
                .collect();
            evicting_map
                .insert_discovered_batch(batch, compare_discovered_generations, false, true)
                .await;
        } else {
            // Order newest `atime` first so `demote_to_lru` places oldest at the eviction tail.
            let mut batch: Vec<_> = parsed
                .into_iter()
                .map(|p| {
                    let secs = seconds_since_anchor_from_atime(&p.file_name, p.atime, anchor_time);
                    make_discovered_entry(
                        p.key,
                        p.generation,
                        p.version,
                        p.data_size,
                        block_size,
                        p.mtime,
                        secs,
                        shared_context,
                    )
                })
                .collect();
            batch.sort_unstable_by_key(|b| cmp::Reverse(b.2));
            for sub in batch.chunks(DISCOVERED_INSERT_BATCH) {
                evicting_map
                    .insert_discovered_batch(
                        sub.iter().cloned(),
                        compare_discovered_generations,
                        true,
                        false,
                    )
                    .await;
            }
        }
    }

    if is_eager_complete {
        let next_gen = max_generation.checked_add(1).ok_or_else(|| {
            make_err!(
                Code::ResourceExhausted,
                "Filesystem generation counter exhausted"
            )
        })?;
        return Ok(StartupPlan::Complete {
            next_generation: Generation::new(next_gen),
        });
    }

    let temp_for_floor = shared_context.temp_path.clone();
    let (next_gen, watermark_ceiling) =
        spawn_blocking!("filesystem_store_generation_floor", move || {
            compute_background_generation_floor(&temp_for_floor, max_generation, temp_dirs_writable)
        })
        .await
        .err_tip(|| "Failed joining generation floor task")??;

    Ok(StartupPlan::BackgroundColdScan {
        next_generation: Generation::new(next_gen),
        watermark_ceiling,
        open_dirs,
        initial_entries,
    })
}

async fn run_background_hydration<Fe: FileEntry>(
    weak_store: Weak<FilesystemStore<Fe>>,
    snapshot: Arc<PersistedSnapshot>,
) {
    let started = Instant::now();
    let snap_for_order = snapshot.clone();
    let Ok(order) = spawn_blocking!("filesystem_store_hydration_order", move || {
        snap_for_order.hydration_order()
    })
    .await
    else {
        if let Some(store) = weak_store.upgrade() {
            store.startup_done_tx.send_replace(true);
        }
        return;
    };
    let total = order.len();
    let chunk_size = {
        let Some(store) = weak_store.upgrade() else {
            return;
        };
        store.test_hooks.hydration_insert_chunk()
    };

    for chunk in order.chunks(chunk_size) {
        let Some(store) = weak_store.upgrade() else {
            return;
        };
        if store.shutdown_requested.load(Ordering::Acquire) {
            store.startup_done_tx.send_replace(true);
            return;
        }
        let Some(promotion) = store.try_begin_promotion() else {
            store.startup_done_tx.send_replace(true);
            return;
        };
        let mut batch = Vec::with_capacity(chunk.len());
        let mut claimed_keys = Vec::with_capacity(chunk.len());
        let mut claimed_slots = ClaimedSlots::new(&snapshot);
        for &slot in chunk {
            if !snapshot.try_claim_slot(slot) {
                continue;
            }
            claimed_slots.push(slot);
            let discovered = slot_to_discovered_entry::<Fe>(
                &snapshot,
                slot,
                store.block_size,
                &store.shared_context,
            );
            let owned_key: StoreKey<'static> = discovered.0.clone().into();
            if store.startup_removed.lock().contains(&owned_key) {
                discovered.1.unref().await;
                continue;
            }
            claimed_keys.push((owned_key, Arc::clone(&discovered.1)));
            batch.push(discovered);
        }
        store
            .test_hooks
            .hydration_after_prepare
            .wait_if_held()
            .await;
        if !batch.is_empty() {
            store
                .evicting_map
                .insert_discovered_batch(batch, compare_discovered_generations, true, true)
                .await;
            for (key, candidate) in claimed_keys {
                store.drop_hydrated_if_removed(&key, &candidate).await;
            }
        }
        // Finish the claimed slots before releasing the permit: the permit's
        // drop is what wakes waiters, and they test the slots.
        drop(claimed_slots);
        drop(promotion);
        drop(store);
        tokio::task::yield_now().await;
    }

    if let Some(store) = weak_store.upgrade() {
        *store.persisted_snapshot.write() = None;
        store.has_persisted_snapshot.store(false, Ordering::Release);
        store.forget_startup_removed();
        store.startup_done_tx.send_replace(true);
        info!(
            content_path = %store.shared_context.content_path,
            hydrated_entries = total,
            elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "Filesystem store finished background persisted-index hydration"
        );
    }
}

fn open_v2_scan_dirs_sync(content_root: &str) -> Result<Vec<OpenScanDir>, Error> {
    let mut dirs = Vec::new();
    for (folder, file_type, version) in [
        (STR_FOLDER_V2, FileType::String, Version::V2),
        (DIGEST_FOLDER_V2, FileType::Digest, Version::V2),
    ] {
        let path_root = format!("{content_root}/{folder}");
        match std::fs::read_dir(&path_root) {
            Ok(rd) => dirs.push(OpenScanDir {
                read_dir: rd,
                path_root,
                file_type,
                version,
            }),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(Error::from(err)
                    .append("Failed opening content directory for iterating in filesystem store"));
            }
        }
    }
    Ok(dirs)
}

async fn run_background_cold_scan<Fe: FileEntry>(
    weak_store: Weak<FilesystemStore<Fe>>,
    open_dirs: Vec<OpenScanDir>,
    initial_entries: usize,
) {
    let started = Instant::now();
    let mut dirs = open_dirs;
    let mut attempt = 0_u32;
    let (completed_all, total_scanned, scan_err) = loop {
        match cold_scan_inner(weak_store.clone(), dirs, initial_entries).await {
            Ok((true, total_scanned)) => break (true, total_scanned, None),
            Ok((false, total_scanned)) => break (false, total_scanned, None),
            Err(err) => {
                attempt += 1;
                let Some(store) = weak_store.upgrade() else {
                    return;
                };
                if store.shutdown_requested.load(Ordering::Acquire)
                    || attempt >= COLD_SCAN_MAX_ATTEMPTS
                {
                    break (false, initial_entries, Some(err));
                }
                warn!(
                    content_path = %store.shared_context.content_path,
                    attempt,
                    ?err,
                    "Filesystem store background directory scan failed; retrying"
                );
                let content_path = store.shared_context.content_path.clone();
                drop(store);
                sleep(COLD_SCAN_RETRY_BASE.saturating_mul(1 << (attempt - 1).min(4))).await;
                let content_for_open = content_path.clone();
                match spawn_blocking!("filesystem_store_reopen_cold_dirs", move || {
                    open_v2_scan_dirs_sync(&content_for_open)
                })
                .await
                .err_tip(|| "Failed joining filesystem store reopen cold dirs")
                {
                    Ok(Ok(reopened)) => dirs = reopened,
                    Ok(Err(reopen_err)) => break (false, initial_entries, Some(reopen_err)),
                    Err(join_err) => break (false, initial_entries, Some(join_err)),
                }
            }
        }
    };

    let Some(store) = weak_store.upgrade() else {
        return;
    };
    if let Some(err) = scan_err {
        error!(
            content_path = %store.shared_context.content_path,
            ?err,
            "Filesystem store background directory scan failed"
        );
        store.cold_scan_failed.store(true, Ordering::Release);
    }
    if completed_all {
        info!(
            content_path = %store.shared_context.content_path,
            scanned_entries = total_scanned,
            elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "Filesystem store finished background directory scan"
        );
        store.evicting_map.reorder_by_seconds_since_anchor().await;
        drop(store.evicting_map.evict_to_capacity().await);
    }
    store.cold_scan_tracker.finish(completed_all);
    store.forget_startup_removed();
    store.startup_done_tx.send_replace(true);
    if completed_all {
        store.persist_index_after_cold_scan().await;
    }
    store.post_scan_index_persist_tx.send_replace(true);
}

async fn cold_scan_inner<Fe: FileEntry>(
    weak_store: Weak<FilesystemStore<Fe>>,
    mut open_dirs: Vec<OpenScanDir>,
    initial_entries: usize,
) -> Result<(bool, usize), Error> {
    let mut total_scanned = initial_entries;
    let mut completed_all = true;

    'dirs: while let Some(mut open_dir) = open_dirs.pop() {
        loop {
            let Some(store) = weak_store.upgrade() else {
                return Ok((false, total_scanned));
            };
            if store.shutdown_requested.load(Ordering::Acquire) {
                completed_all = false;
                break 'dirs;
            }
            store
                .test_hooks
                .cold_scan_before_readdir
                .wait_if_held()
                .await;
            if store.shutdown_requested.load(Ordering::Acquire) {
                completed_all = false;
                break 'dirs;
            }
            if store.test_hooks.consume_reopen_cold_scan_dir() {
                let path_root = open_dir.path_root.clone();
                let path_for_err = path_root.clone();
                drop(store);
                let reopened = spawn_blocking!("filesystem_store_reopen_scan_dir", move || {
                    std::fs::read_dir(&path_root)
                })
                .await
                .err_tip(|| "Failed joining filesystem store reopen scan dir")?
                .map_err(|err| {
                    Error::from(err)
                        .append(format!("Failed reopening {path_for_err} for cold scan"))
                })?;
                open_dir.read_dir = reopened;
                continue;
            }
            if store.test_hooks.consume_cold_scan_readdir_failure() {
                return Err(make_err!(
                    Code::Internal,
                    "Injected filesystem store cold scan readdir failure"
                ));
            }
            let readdir_chunk = store.test_hooks.cold_scan_readdir_chunk();
            drop(store);

            let path_root = open_dir.path_root.clone();
            let file_type = open_dir.file_type;
            let version = open_dir.version;
            let mut rd = open_dir.read_dir;
            let join_result = spawn_blocking!("filesystem_store_cold_readdir", move || {
                let chunk = read_dir_chunk_sync(&mut rd, readdir_chunk);
                (rd, chunk)
            })
            .await
            .err_tip(|| "Failed joining filesystem store cold readdir")?;
            let (rd_back, raw_chunk) = join_result;
            let raw_chunk = raw_chunk.map_err(|err| {
                Error::from(err).append(format!(
                    "Failed reading directory entries under {path_root}"
                ))
            })?;
            open_dir.read_dir = rd_back;
            if raw_chunk.is_empty() {
                break;
            }

            let Some(store) = weak_store.upgrade() else {
                return Ok((false, total_scanned));
            };
            if store.shutdown_requested.load(Ordering::Acquire) {
                completed_all = false;
                break 'dirs;
            }
            let allow_unlink = !store.shared_context.content_mutation_gate.is_frozen();
            let (parsed, chunk_max_gen) = match stat_and_parse_entries(
                path_root.clone(),
                file_type,
                version,
                raw_chunk,
                allow_unlink,
            )
            .await
            {
                Ok(parsed) => parsed,
                Err(err) => {
                    error!(
                        content_path = %store.shared_context.content_path,
                        path_root = %path_root,
                        ?err,
                        "Filesystem store cold scan failed to stat directory entries"
                    );
                    return Err(err);
                }
            };

            if chunk_max_gen > 0 {
                store.bump_generation_above(chunk_max_gen);
            }
            total_scanned += parsed.len();

            let mut ready_batch = Vec::with_capacity(parsed.len());
            let mut superseded_to_retire: Vec<Arc<Fe>> = Vec::new();
            for p in parsed {
                store
                    .test_hooks
                    .note_cold_scan_observed(&p.key, p.generation.inner());
                // A live upload already owns this on-disk generation. Do not
                // insert a second Arc: `emplace_file`'s `insert_if` is the sole
                // publisher of `(key, G)`, and `drop_scanned_if_superseded`
                // must not later `ptr_eq` the scan's copy after `_live_emplace`
                // drops. Dropping this parsed entry does not unref the file
                // (`EncodedFilePath` only deletes `Temp` paths).
                if store.is_live_emplaced(&p.key, p.generation.inner()) {
                    store
                        .test_hooks
                        .note_cold_scan_skipped_live(&p.key, p.generation.inner());
                    continue;
                }
                let secs =
                    seconds_since_anchor_from_atime(&p.file_name, p.atime, &store.anchor_time);
                let (borrow_key, entry, entry_secs) = make_discovered_entry::<Fe>(
                    p.key.clone(),
                    p.generation,
                    p.version,
                    p.data_size,
                    store.block_size,
                    p.mtime,
                    secs,
                    &store.shared_context,
                );
                if let Some(superseded_gen) = store.cold_scan_tracker.superseded_generation(&p.key)
                    && p.generation.inner() < superseded_gen
                {
                    superseded_to_retire.push(entry);
                    continue;
                }
                ready_batch.push((borrow_key, entry, entry_secs));
            }
            for stale in superseded_to_retire {
                stale.unref().await;
            }

            ready_batch.sort_unstable_by_key(|b| cmp::Reverse(b.2));
            drop(store);

            for sub in ready_batch.chunks(DISCOVERED_INSERT_BATCH) {
                let Some(store) = weak_store.upgrade() else {
                    return Ok((false, total_scanned));
                };
                if store.shutdown_requested.load(Ordering::Acquire) {
                    completed_all = false;
                    break 'dirs;
                }
                store
                    .test_hooks
                    .cold_scan_before_insert
                    .wait_if_held()
                    .await;
                if store.shutdown_requested.load(Ordering::Acquire) {
                    completed_all = false;
                    break 'dirs;
                }
                store
                    .evicting_map
                    .insert_discovered_batch(
                        sub.iter().cloned(),
                        compare_discovered_generations,
                        true,
                        false,
                    )
                    .await;
                store.test_hooks.cold_scan_after_insert.wait_if_held().await;
                if store.shutdown_requested.load(Ordering::Acquire) {
                    completed_all = false;
                    break 'dirs;
                }
                for (borrow_key, entry, _) in sub {
                    let owned_key: StoreKey<'static> = borrow_key.clone().into();
                    store.drop_scanned_if_superseded(&owned_key, entry).await;
                }
                store.cold_scan_tracker.notify_progress();
                drop(store);
                tokio::task::yield_now().await;
            }
        }
    }

    Ok((completed_all, total_scanned))
}

// Sometimes we get files to emplace that are identical to the existing files
// Due to the evict/remove/replace cycle taking some amount of time, we actually
// want to drop these
// Return value is "is duplicate"
pub async fn check_duplicate_files<Fe>(
    evicting_map: &Arc<FsEvictingMap<'_, Fe>>,
    key: &StoreKey<'static>,
    entry: &Arc<Fe>,
) -> Result<bool, Error>
where
    Fe: FileEntry,
{
    let temp_file_encoded_file_path = entry.get_encoded_file_path().write().await;
    let maybe_existing_item = evicting_map.get(&key.borrow().into_owned()).await;
    if let Some(existing_item) = maybe_existing_item {
        if Arc::ptr_eq(entry, &existing_item) {
            warn!("Tried to check duplicate of an entry we already have!");
            return Ok(true);
        }
        let existing_item_encoded_file_path = existing_item.get_encoded_file_path().write().await;
        if entry.data_size() == existing_item.data_size() {
            const CHUNK_SIZE: usize = 16 * 1024; // 16kb chunks, kinda picked out of the air
            let file_length = entry.data_size();
            let existing_path = existing_item_encoded_file_path.get_file_path();
            let temp_path = temp_file_encoded_file_path.get_file_path();
            trace!(?existing_path, ?temp_path, "Checking duplicate files");
            let mut temp_file = fs::open_file(&temp_path, 0, file_length).await?;
            let mut existing_file = match fs::open_file(&existing_path, 0, file_length).await {
                Ok(file) => file,
                Err(err) if err.code == Code::NotFound => {
                    warn!(
                        ?key,
                        ?err,
                        "Map/disk divergence in check_duplicate_files: dropping stale entry",
                    );
                    // Removal calls unref(), which needs the path lock. Release
                    // both locks and the open file before running callbacks.
                    drop(temp_file);
                    drop(existing_item_encoded_file_path);
                    drop(temp_file_encoded_file_path);
                    evicting_map
                        .remove_if(key, |map_entry| Arc::ptr_eq(map_entry, &existing_item))
                        .await;
                    return Ok(false);
                }
                Err(err) => return Err(err),
            };

            let mut temp_buffer: [u8; CHUNK_SIZE] = [0; CHUNK_SIZE];
            let mut existing_buffer: [u8; CHUNK_SIZE] = [0; CHUNK_SIZE];
            for offset in (0..file_length).step_by(CHUNK_SIZE) {
                let buffer_size = if offset + (CHUNK_SIZE as u64) <= file_length {
                    CHUNK_SIZE
                } else if file_length < CHUNK_SIZE as u64 {
                    usize::try_from(file_length)
                        .expect("Always succeeds because file_length < 16384")
                } else {
                    usize::try_from(file_length - offset).expect("Always succeeds because offset < file_length, and offset-file_length must be < 16384")
                };
                if let Err(err) = temp_file.read_exact(&mut temp_buffer[0..buffer_size]).await {
                    warn!(
                        ?err,
                        ?temp_path,
                        file_length,
                        offset,
                        buffer_size,
                        "Failed to read temp file, skipping duplicate check"
                    );
                    return Ok(false);
                }
                if let Err(err) = existing_file
                    .read_exact(&mut existing_buffer[0..buffer_size])
                    .await
                {
                    warn!(
                        ?err,
                        ?existing_path,
                        file_length,
                        offset,
                        buffer_size,
                        "Failed to read existing, skipping duplicate check"
                    );
                    return Ok(false);
                }
                if temp_buffer.ne(&existing_buffer) {
                    trace!(
                        ?existing_path,
                        ?temp_path,
                        "Files are different, so non-duplicate"
                    );
                    return Ok(false);
                }
            }
            trace!(
                ?existing_path,
                ?temp_path,
                "Identical files, so don't need to edit, skipping emplace"
            );
            drop(existing_file);
            drop(temp_file);
            drop(existing_item_encoded_file_path);
            drop(temp_file_encoded_file_path);
            // Comparison can overlap eviction. An identical retired file no
            // longer satisfies this upload unless it is still the mapped entry.
            return Ok(evicting_map
                .get(key)
                .await
                .is_some_and(|current| Arc::ptr_eq(&current, &existing_item)));
        }
        trace!(
            entry_data_size = entry.data_size(),
            existing_data_size = existing_item.data_size(),
            existing_path = ?existing_item_encoded_file_path.get_file_path(),
            "Different data sizes, so non-duplicate"
        );
    } else {
        trace!(
            temp_file = ?temp_file_encoded_file_path.get_file_path(),
            "No existing entry, so not duplicate"
        );
    }
    Ok(false)
}

/// Deletes a digest's `.exec` variant (see
/// [`FilesystemStore::get_executable_hardlink_source`]) when that digest is
/// evicted or replaced in the primary CAS `evicting_map`. Without this, the
/// `.exec` directory is invisible to `max_bytes` and is only ever cleared by
/// the startup `remove_dir_all`, so it grows without bound at runtime (#2474).
/// Tying its lifetime to the primary entry instead bounds total disk use to
/// roughly `2 * max_bytes` in the worst case (every blob also executable).
#[cfg(unix)]
#[derive(Debug)]
struct ExecutableVariantRemover {
    content_path: String,
}

#[cfg(unix)]
impl RemoveItemCallback for ExecutableVariantRemover {
    fn callback<'a>(
        &'a self,
        store_key: StoreKey<'a>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let StoreKey::Digest(digest) = store_key else {
                return;
            };
            let variant_path = format!(
                "{}{EXECUTABLE_DIR_SUFFIX}/{DIGEST_FOLDER_V2}/{digest}",
                self.content_path
            );
            match fs::remove_file(&variant_path).await {
                Ok(()) => debug!(
                    ?variant_path,
                    "Deleted executable variant for evicted digest"
                ),
                // Common case: no variant was ever materialized for this digest.
                Err(err) if err.code == Code::NotFound => {}
                Err(err) => warn!(
                    ?variant_path,
                    ?err,
                    "Failed to delete executable variant for evicted digest"
                ),
            }
        })
    }
}

#[cfg(unix)]
#[derive(Debug)]
struct ExecutableLockEntry {
    mutex: Arc<TokioMutex<()>>,
    claimants: usize,
}

#[cfg(unix)]
type ExecutableLockMap = Arc<parking_lot::Mutex<HashMap<DigestInfo, ExecutableLockEntry>>>;

#[cfg(unix)]
fn release_executable_lock_claimant(
    map: &mut HashMap<DigestInfo, ExecutableLockEntry>,
    digest: DigestInfo,
) {
    if let std::collections::hash_map::Entry::Occupied(mut entry) = map.entry(digest) {
        entry.get_mut().claimants -= 1;
        if entry.get().claimants == 0 {
            entry.remove();
        }
    }
}

#[cfg(unix)]
#[derive(Debug)]
struct ExecutableLockHandle {
    locks: ExecutableLockMap,
    digest: DigestInfo,
    mutex: Arc<TokioMutex<()>>,
    active: bool,
}

#[cfg(unix)]
impl ExecutableLockHandle {
    fn acquire_from(locks: &ExecutableLockMap, digest: DigestInfo) -> Self {
        let mut map = locks.lock();
        let entry = map.entry(digest).or_insert_with(|| ExecutableLockEntry {
            mutex: Arc::new(TokioMutex::new(())),
            claimants: 0,
        });
        entry.claimants += 1;
        let mutex = entry.mutex.clone();
        drop(map);
        Self {
            locks: locks.clone(),
            digest,
            mutex,
            active: true,
        }
    }

    async fn lock(mut self) -> ExecutableLockGuard {
        let guard = self.mutex.clone().lock_owned().await;
        self.active = false;
        ExecutableLockGuard {
            locks: self.locks.clone(),
            digest: self.digest,
            guard: Some(guard),
        }
    }
}

#[cfg(unix)]
impl Drop for ExecutableLockHandle {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut map = self.locks.lock();
        release_executable_lock_claimant(&mut map, self.digest);
    }
}

#[cfg(unix)]
#[derive(Debug)]
struct ExecutableLockGuard {
    locks: ExecutableLockMap,
    digest: DigestInfo,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

#[cfg(unix)]
impl Drop for ExecutableLockGuard {
    fn drop(&mut self) {
        let mut map = self.locks.lock();
        drop(self.guard.take());
        release_executable_lock_claimant(&mut map, self.digest);
    }
}

#[cfg(unix)]
struct RemoveTempOnFail<'a>(&'a OsStr);

#[cfg(unix)]
impl Drop for RemoveTempOnFail<'_> {
    fn drop(&mut self) {
        if let Err(err) = std::fs::remove_file(self.0)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            warn!(
                temp_path = ?self.0,
                ?err,
                "Failed to remove partial executable-variant temp file"
            );
        }
    }
}

#[derive(Debug, MetricsComponent)]
pub struct FilesystemStore<Fe: FileEntry = FileEntryImpl> {
    #[metric]
    shared_context: Arc<SharedContext>,
    #[metric(group = "evicting_map")]
    evicting_map: Arc<FsEvictingMap<'static, Fe>>,
    #[metric(help = "Block size of the configured filesystem")]
    block_size: u64,
    #[metric(help = "Size of the configured read buffer size")]
    read_buffer_size: usize,
    /// See [`FilesystemSpec::evict_page_cache`]. When false (the default) the
    /// per-blob `posix_fadvise(DONTNEED)` calls are skipped.
    evict_page_cache: bool,
    weak_self: Weak<Self>,
    rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    /// Limits concurrent write operations to prevent disk I/O saturation.
    write_semaphore: Option<Semaphore>,
    /// A monotonic counter by which we stamp newly added files.
    next_generation: AtomicU64,
    anchor_time: SystemTime,
    temp_dirs_writable: bool,
    generation_watermark_ceiling: AtomicU64,
    persisted_snapshot: parking_lot::RwLock<Option<Arc<PersistedSnapshot>>>,
    has_persisted_snapshot: AtomicBool,
    cold_scan_tracker: Arc<ColdScanTracker>,
    startup_done_tx: watch::Sender<bool>,
    /// Set when `persist_index_after_cold_scan` returns, or when startup
    /// does not run a cold-scan persist. Tests wait on this instead of
    /// sleeping after the index file appears.
    post_scan_index_persist_tx: watch::Sender<bool>,
    shutdown_requested: Arc<AtomicBool>,
    startup_removed: parking_lot::Mutex<HashSet<StoreKey<'static>>>,
    /// `(key, generation)` of every `emplace_file` between publishing its file
    /// and finishing its map insert.
    live_emplaced: parking_lot::Mutex<HashSet<(StoreKey<'static>, u64)>>,
    /// When set, reads that miss the map during a cold scan report not-found
    /// instead of waiting for the scan. Set on the action-cache store, where a
    /// miss means re-execute; CAS reads keep waiting.
    cold_scan_reads_miss: AtomicBool,
    test_hooks: FilesystemStoreTestHooks,
    mutation_epoch: Arc<AtomicU64>,
    live_index_valid: AtomicBool,
    index_write: TokioMutex<()>,
    index_generation: AtomicU64,
    in_flight_promotions: AtomicUsize,
    promotion_drain: Notify,
    hydration_batch_notify: Notify,
    cold_scan_failed: AtomicBool,
    /// See [`FlushCoalescer`]: amortizes the per-blob `F_FULLFSYNC` cost
    /// across concurrent uploads without weakening durability. `None` when
    /// the sentinel could not be created (e.g. read-only content volume);
    /// uploads then fall back to per-file `sync_all`, matching the old
    /// behavior (and such stores fail at write time anyway).
    #[cfg(target_os = "macos")]
    flush_coalescer: Option<Arc<FlushCoalescer>>,
    /// Per-digest single-flight locks guarding creation of the executable
    /// variant in `{content_path}.exec`, so each variant's writable fd is
    /// opened at most once at a time and an entry lives in the map for as long
    /// as any caller or in-flight blocking copy still claims that digest.
    #[cfg(unix)]
    executable_locks: ExecutableLockMap,
    /// False when the startup wipe could not safely remove old executable
    /// variants from a read-only filesystem. Ordinary CAS reads remain
    /// available, but executable hardlink sources must not reuse stale files.
    #[cfg(unix)]
    executable_variants_enabled: bool,
}

struct PromotionPermit<'a, Fe: FileEntry> {
    store: &'a FilesystemStore<Fe>,
}

/// Marks every slot a batch claimed as finished when the batch ends, however
/// it ends (completion, early return, or cancellation), so a reader waiting on
/// a claimed slot waits for that batch alone.
struct ClaimedSlots {
    snapshot: Arc<PersistedSnapshot>,
    slots: Vec<HydrationSlot>,
}

impl ClaimedSlots {
    fn new(snapshot: &Arc<PersistedSnapshot>) -> Self {
        Self {
            snapshot: snapshot.clone(),
            slots: Vec::new(),
        }
    }

    fn push(&mut self, slot: HydrationSlot) {
        self.slots.push(slot);
    }
}

impl Drop for ClaimedSlots {
    fn drop(&mut self) {
        for slot in &self.slots {
            self.snapshot.mark_slot_finished(*slot);
        }
    }
}

/// Registers a live `emplace_file` generation so the cold scan's tombstone
/// re-check does not retire the file that upload just published.
struct LiveEmplace<Fe: FileEntry> {
    store: Weak<FilesystemStore<Fe>>,
    key: StoreKey<'static>,
    generation: u64,
}

impl<Fe: FileEntry> Drop for LiveEmplace<Fe> {
    fn drop(&mut self) {
        if let Some(store) = self.store.upgrade() {
            store
                .live_emplaced
                .lock()
                .remove(&(self.key.clone(), self.generation));
        }
    }
}

impl<Fe: FileEntry> Drop for PromotionPermit<'_, Fe> {
    fn drop(&mut self) {
        self.store.end_promotions();
    }
}

impl<Fe: FileEntry> FilesystemStore<Fe> {
    pub async fn new(spec: &FilesystemSpec) -> Result<Arc<Self>, Error> {
        Self::new_with_timeout_and_rename_fn(spec, |from, to| std::fs::rename(from, to)).await
    }

    pub async fn new_with_eager_scan_limit(
        spec: &FilesystemSpec,
        eager_scan_max_entries: usize,
    ) -> Result<Arc<Self>, Error> {
        Self::new_inner(
            spec,
            |from, to| std::fs::rename(from, to),
            eager_scan_max_entries,
            FilesystemStoreTestHooks::default(),
        )
        .await
    }

    pub async fn new_with_test_hooks(
        spec: &FilesystemSpec,
        eager_scan_max_entries: usize,
        test_hooks: FilesystemStoreTestHooks,
    ) -> Result<Arc<Self>, Error> {
        Self::new_inner(
            spec,
            |from, to| std::fs::rename(from, to),
            eager_scan_max_entries,
            test_hooks,
        )
        .await
    }

    pub async fn new_with_timeout_and_rename_fn(
        spec: &FilesystemSpec,
        rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    ) -> Result<Arc<Self>, Error> {
        Self::new_inner(
            spec,
            rename_fn,
            DEFAULT_EAGER_SCAN_MAX_ENTRIES,
            FilesystemStoreTestHooks::default(),
        )
        .await
    }

    async fn new_inner(
        spec: &FilesystemSpec,
        rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
        eager_scan_max_entries: usize,
        test_hooks: FilesystemStoreTestHooks,
    ) -> Result<Arc<Self>, Error> {
        async fn create_subdirs(path: &str) -> Result<bool, Error> {
            let mut writable = true;
            for folder in [STR_FOLDER_V2, DIGEST_FOLDER_V2] {
                let dir = format!("{path}/{folder}");
                writable &= fs::call_with_permit(move |_| match std::fs::create_dir_all(&dir) {
                    Ok(()) => Ok(true),
                    Err(err) if matches!(err.kind(), std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem) => {
                        warn!(%dir, ?err, "Cannot create directory on read-only volume; retaining legacy files");
                        Ok(false)
                    }
                    Err(err) => Err(Error::from(err).append(format!("Failed to create directory {dir}"))),
                }).await?;
            }
            Ok(writable)
        }

        let startup_started = Instant::now();
        let now = SystemTime::now();
        let block_size = if spec.block_size == 0 {
            DEFAULT_BLOCK_SIZE
        } else {
            spec.block_size
        };

        // Check for a clean-shutdown persisted index before `create_subdirs`
        // touches `content_path`, so directory `mtime`/`ctime` fingerprints match.
        let content_for_idx = spec.content_path.clone();
        let temp_for_idx = spec.temp_path.clone();
        let loaded_persisted = spawn_blocking!("filesystem_store_load_index", move || {
            try_load_persisted_index_sync(&content_for_idx, &temp_for_idx, block_size, now)
        })
        .await
        .err_tip(|| "Failed joining persisted-index load task")?;

        let empty_policy = nativelink_config::stores::EvictionPolicy::default();
        let eviction_policy = spec.eviction_policy.as_ref().unwrap_or(&empty_policy);
        let evicting_map = Arc::new(EvictingMap::new(eviction_policy, now));

        // Create the generation-aware temp and content directories.
        let temp_dirs_writable = create_subdirs(&spec.temp_path).await?;
        let content_dirs_writable = create_subdirs(&spec.content_path).await?;
        // Nothing to migrate into; skip the scan rather than warn per file.
        let migrate = temp_dirs_writable && content_dirs_writable;

        // Executable-variant directory: a sibling of `content_path` holding
        // per-digest 0o555 copies used as hardlink sources for executable
        // inputs (see `get_executable_hardlink_source`). Cleared on writable
        // startup — the variants are regenerable and we never want a stale one
        // to leak across runs. If a read-only filesystem prevents the wipe,
        // ordinary CAS reads remain enabled but executable variants do not.
        // Unix-only: the executable bit (and the ETXTBSY race it guards
        // against) does not apply on Windows.
        #[cfg(unix)]
        let executable_variants_enabled = {
            let enabled = prepare_executable_dir(&spec.content_path).await?;
            if !enabled {
                warn!(
                    executable_dir = %format!("{}{EXECUTABLE_DIR_SUFFIX}", spec.content_path),
                    "Executable directory is not writable; serving CAS reads with executable variants disabled"
                );
            }
            if enabled {
                // Only register cleanup when executable variants are enabled.
                // Otherwise surviving variants are deliberately quarantined,
                // and repeated deletion warnings would obscure the fallback.
                evicting_map.add_remove_callback(RemoveCallbackHolder::new(Arc::new(
                    ExecutableVariantRemover {
                        content_path: spec.content_path.clone(),
                    },
                )));
            }
            enabled
        };

        let shared_context = Arc::new(SharedContext {
            active_drop_spawns: AtomicU64::new(0),
            temp_path: spec.temp_path.clone(),
            content_path: spec.content_path.clone(),
            content_mutation_gate: ContentMutationGate::new(),
        });

        prune_temp_path(&shared_context.temp_path).await?;

        let plan = plan_store_startup(
            evicting_map.as_ref(),
            &now,
            &shared_context,
            block_size,
            rename_fn,
            migrate,
            temp_dirs_writable,
            eager_scan_max_entries,
            loaded_persisted,
        )
        .await?;

        let read_buffer_size = if spec.read_buffer_size == 0 {
            DEFAULT_BUFF_SIZE
        } else {
            spec.read_buffer_size as usize
        };
        let write_semaphore = if spec.max_concurrent_writes > 0 {
            Some(Semaphore::new(spec.max_concurrent_writes))
        } else {
            None
        };
        // Never make construction fail over the durability optimization:
        // a read-only content volume must still serve reads, exactly as
        // it did before the coalescer existed.
        #[cfg(target_os = "macos")]
        let flush_coalescer = FlushCoalescer::for_content_path(&shared_context.content_path)
            .await
            .inspect_err(|err| {
                warn!(
                    ?err,
                    "Failed to create flush coalescer; falling back to per-file sync_all"
                );
            })
            .ok();

        let (
            next_generation,
            watermark_ceiling,
            initial_snapshot,
            is_cold_scan,
            is_startup_done,
            bg_action,
        ) = match plan {
            StartupPlan::Complete { next_generation } => {
                (next_generation, 0, None, false, true, None)
            }
            StartupPlan::BackgroundHydrate {
                next_generation,
                snapshot,
            } => (
                next_generation,
                0,
                Some(snapshot.clone()),
                false,
                false,
                Some(EitherBg::Hydrate(snapshot)),
            ),
            StartupPlan::BackgroundColdScan {
                next_generation,
                watermark_ceiling,
                open_dirs,
                initial_entries,
            } => (
                next_generation,
                watermark_ceiling,
                None,
                true,
                false,
                Some(EitherBg::ColdScan(open_dirs, initial_entries)),
            ),
        };

        let (startup_done_tx, _) = watch::channel(is_startup_done);
        let (post_scan_index_persist_tx, _) = watch::channel(!is_cold_scan);
        let has_snapshot = initial_snapshot.is_some();
        let store = Arc::new_cyclic(|weak_self| Self {
            shared_context,
            evicting_map,
            block_size,
            read_buffer_size,
            evict_page_cache: spec.evict_page_cache,
            weak_self: weak_self.clone(),
            rename_fn,
            next_generation: AtomicU64::new(next_generation.inner()),
            anchor_time: now,
            temp_dirs_writable,
            generation_watermark_ceiling: AtomicU64::new(watermark_ceiling),
            persisted_snapshot: parking_lot::RwLock::new(initial_snapshot),
            has_persisted_snapshot: AtomicBool::new(has_snapshot),
            cold_scan_tracker: Arc::new(ColdScanTracker::new(is_cold_scan)),
            startup_done_tx,
            post_scan_index_persist_tx,
            shutdown_requested: Arc::new(AtomicBool::new(false)),
            startup_removed: parking_lot::Mutex::new(HashSet::new()),
            live_emplaced: parking_lot::Mutex::new(HashSet::new()),
            cold_scan_reads_miss: AtomicBool::new(false),
            test_hooks,
            mutation_epoch: Arc::new(AtomicU64::new(0)),
            live_index_valid: AtomicBool::new(false),
            index_write: TokioMutex::new(()),
            index_generation: AtomicU64::new(0),
            in_flight_promotions: AtomicUsize::new(0),
            promotion_drain: Notify::new(),
            hydration_batch_notify: Notify::new(),
            cold_scan_failed: AtomicBool::new(false),
            write_semaphore,
            #[cfg(target_os = "macos")]
            flush_coalescer,
            #[cfg(unix)]
            executable_locks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            #[cfg(unix)]
            executable_variants_enabled,
        });

        match bg_action {
            Some(EitherBg::Hydrate(snapshot)) => {
                let total = snapshot.digest_records.len() + snapshot.string_records.len();
                info!(
                    content_path = %store.shared_context.content_path,
                    persisted_entries = total,
                    next_generation = next_generation.inner(),
                    startup_elapsed_ms = u64::try_from(startup_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "Filesystem store loaded persisted index; hydrating eviction map in background"
                );
                let weak = Arc::downgrade(&store);
                background_spawn!(
                    "filesystem_store_hydrate_index",
                    run_background_hydration(weak, snapshot)
                );
            }
            Some(EitherBg::ColdScan(open_dirs, initial_entries)) => {
                info!(
                    content_path = %store.shared_context.content_path,
                    initial_entries,
                    next_generation = next_generation.inner(),
                    startup_elapsed_ms = u64::try_from(startup_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "Filesystem store ready; continuing cold directory scan in background"
                );
                let weak = Arc::downgrade(&store);
                background_spawn!(
                    "filesystem_store_cold_scan",
                    run_background_cold_scan(weak, open_dirs, initial_entries)
                );
            }
            None => {}
        }

        Ok(store)
    }

    pub fn is_background_scan_complete(&self) -> bool {
        *self.startup_done_tx.borrow()
    }

    pub async fn wait_for_background_scan(&self) {
        let mut rx = self.startup_done_tx.subscribe();
        drop(rx.wait_for(|done| *done).await);
    }

    /// Waits until the post-cold-scan index persist has finished, including
    /// publishing or invalidating `live_index_valid`.
    pub async fn wait_for_post_scan_index_persist(&self) {
        let mut rx = self.post_scan_index_persist_tx.subscribe();
        drop(rx.wait_for(|done| *done).await);
    }

    pub fn live_index_is_valid(&self) -> bool {
        self.live_index_valid.load(Ordering::SeqCst)
    }

    pub fn mutation_epoch(&self) -> u64 {
        self.mutation_epoch.load(Ordering::SeqCst)
    }

    fn bump_generation_above(&self, seen_generation: u64) {
        if let Some(min_next) = seen_generation.checked_add(1) {
            self.next_generation.fetch_max(min_next, Ordering::AcqRel);
        }
    }

    /// Makes reads that miss the map during a cold scan report not-found
    /// instead of waiting for the scan. For the action cache, where a miss
    /// re-executes the action; CAS stores leave this off.
    pub fn set_cold_scan_reads_miss(&self, enabled: bool) {
        self.cold_scan_reads_miss.store(enabled, Ordering::Release);
    }

    fn key_was_removed(&self, key: &StoreKey<'_>) -> bool {
        self.startup_removed
            .lock()
            .contains(&key.borrow().into_owned())
    }

    fn record_startup_removed(&self, key: StoreKey<'static>) {
        if self.has_persisted_snapshot.load(Ordering::Acquire)
            || self.cold_scan_tracker.active.load(Ordering::Acquire)
        {
            self.startup_removed.lock().insert(key);
        }
    }

    fn clear_startup_removed(&self, key: &StoreKey<'_>) {
        if !self.has_persisted_snapshot.load(Ordering::Acquire)
            && !self.cold_scan_tracker.active.load(Ordering::Acquire)
        {
            return;
        }
        self.startup_removed
            .lock()
            .remove(&key.borrow().into_owned());
    }

    fn accept_published_generation(&self, key: &StoreKey<'_>, generation: u64) {
        self.cold_scan_tracker.accept_generation(key, generation);
    }

    fn forget_startup_removed(&self) {
        self.startup_removed.lock().clear();
    }

    async fn drop_hydrated_if_removed(&self, key: &StoreKey<'static>, candidate: &Arc<Fe>) {
        if !self.key_was_removed(key) {
            return;
        }
        let _ = self
            .evicting_map
            .remove_if(key, |present| Arc::ptr_eq(present, candidate))
            .await;
    }

    fn is_live_emplaced(&self, key: &StoreKey<'static>, generation: u64) -> bool {
        self.live_emplaced
            .lock()
            .contains(&(key.clone(), generation))
    }

    async fn drop_scanned_if_superseded(&self, key: &StoreKey<'static>, candidate: &Arc<Fe>) {
        let candidate_generation = candidate.generation().inner();
        // A live upload published this file; its own insert decides its fate.
        if self.is_live_emplaced(key, candidate_generation) {
            return;
        }
        let superseded = self.cold_scan_tracker.superseded_generation(key);
        if !self.key_was_removed(key)
            && superseded.is_none_or(|tombstone| candidate_generation >= tombstone)
        {
            return;
        }
        let _ = self
            .evicting_map
            .remove_if(key, |present| Arc::ptr_eq(present, candidate))
            .await;
    }

    fn end_promotions(&self) {
        if self.in_flight_promotions.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.promotion_drain.notify_waiters();
        }
        self.hydration_batch_notify.notify_waiters();
    }

    fn try_begin_promotion(&self) -> Option<PromotionPermit<'_, Fe>> {
        self.in_flight_promotions.fetch_add(1, Ordering::SeqCst);
        if self.shutdown_requested.load(Ordering::SeqCst) {
            self.end_promotions();
            return None;
        }
        Some(PromotionPermit { store: self })
    }

    async fn wait_for_in_flight_promotions(&self) {
        loop {
            let notified = self.promotion_drain.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.in_flight_promotions.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }

    async fn ensure_key_promoted(&self, key: &StoreKey<'_>) {
        let wait_for_cold_scan = !self.cold_scan_reads_miss.load(Ordering::Acquire);
        self.ensure_keys_promoted(core::slice::from_ref(key), wait_for_cold_scan)
            .await;
    }

    async fn ensure_keys_promoted(&self, keys: &[StoreKey<'_>], wait_for_cold_scan: bool) {
        if keys.is_empty() {
            return;
        }
        // Without a snapshot the only remaining work is waiting for the scan.
        if !(self.has_persisted_snapshot.load(Ordering::Acquire)
            || (wait_for_cold_scan && self.cold_scan_tracker.active.load(Ordering::Acquire)))
        {
            return;
        }
        let mut missing = Vec::new();
        for key in keys {
            let owned = key.borrow().into_owned();
            if self.evicting_map.contains_key(&owned) || self.key_was_removed(&owned) {
                continue;
            }
            missing.push(owned);
        }
        if missing.is_empty() {
            return;
        }

        if self.has_persisted_snapshot.load(Ordering::Acquire) {
            self.promote_from_snapshot(&missing).await;
            missing
                .retain(|key| !self.evicting_map.contains_key(key) && !self.key_was_removed(key));
        }
        if missing.is_empty() {
            return;
        }

        if wait_for_cold_scan {
            self.wait_for_cold_keys(&missing).await;
        }
    }

    async fn wait_for_cold_keys(&self, keys: &[StoreKey<'static>]) {
        if keys.is_empty() || !self.cold_scan_tracker.active.load(Ordering::Acquire) {
            return;
        }
        join_all(keys.iter().map(|key| self.wait_for_cold_key(key))).await;
    }

    async fn wait_for_cold_key(&self, key: &StoreKey<'static>) {
        loop {
            if self.evicting_map.contains_key(key) || self.key_was_removed(key) {
                return;
            }
            let notified = self.cold_scan_tracker.progress.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.evicting_map.contains_key(key)
                || self.key_was_removed(key)
                || !self.cold_scan_tracker.active.load(Ordering::Acquire)
            {
                return;
            }
            notified.await;
        }
    }

    async fn promote_from_snapshot(&self, keys: &[StoreKey<'static>]) {
        let Some(promotion) = self.try_begin_promotion() else {
            return;
        };
        let snapshot = self.persisted_snapshot.read().clone();
        let Some(snapshot) = snapshot else {
            return;
        };
        let mut batch = Vec::new();
        let mut claimed_keys = Vec::new();
        let mut claimed_slots = ClaimedSlots::new(&snapshot);
        let mut waiting = Vec::new();
        for key in keys {
            if self.evicting_map.contains_key(key) || self.key_was_removed(key) {
                continue;
            }
            let Some(slot) = snapshot.slot_for_key(key) else {
                continue;
            };
            if snapshot.is_slot_consumed(slot) || !snapshot.try_claim_slot(slot) {
                waiting.push(key.clone());
                continue;
            }
            claimed_slots.push(slot);
            if self.key_was_removed(key) {
                continue;
            }
            let discovered = slot_to_discovered_entry::<Fe>(
                &snapshot,
                slot,
                self.block_size,
                &self.shared_context,
            );
            claimed_keys.push((key.clone(), Arc::clone(&discovered.1)));
            batch.push(discovered);
        }
        if !batch.is_empty() {
            self.evicting_map
                .insert_discovered_batch(batch, compare_discovered_generations, false, true)
                .await;
            for (key, candidate) in claimed_keys {
                self.drop_hydrated_if_removed(&key, &candidate).await;
            }
        }
        drop(claimed_slots);
        drop(promotion);
        for key in waiting {
            self.wait_for_claimed_snapshot_key(&key).await;
        }
    }

    async fn wait_for_claimed_snapshot_key(&self, key: &StoreKey<'static>) {
        loop {
            if self.evicting_map.contains_key(key) || self.key_was_removed(key) {
                return;
            }
            let Some(snapshot) = self.persisted_snapshot.read().clone() else {
                return;
            };
            // `lookup_key` is None when the slot is missing or already claimed.
            // Missing → not our wait. Claimed → wait for the claiming batch.
            let Some(slot) = snapshot.slot_for_key(key) else {
                return;
            };
            if snapshot.lookup_key(key).is_some() || snapshot.is_slot_finished(slot) {
                // Unclaimed, or the claiming batch has finished; the key may
                // have been evicted again since.
                return;
            }
            let notified = self.hydration_batch_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.evicting_map.contains_key(key)
                || self.key_was_removed(key)
                || snapshot.is_slot_finished(slot)
            {
                return;
            }
            if self.persisted_snapshot.read().is_none() {
                return;
            }
            drop(snapshot);
            notified.await;
        }
    }

    fn note_mutation(&self) {
        let generation = self.index_generation.load(Ordering::Acquire);
        self.mutation_epoch.fetch_add(1, Ordering::SeqCst);
        if self.live_index_valid.swap(false, Ordering::SeqCst) {
            self.unlink_persisted_index(generation);
        }
    }

    fn unlink_persisted_index(&self, generation: u64) {
        let path = format!("{}/{PERSISTED_INDEX_FILE}", self.shared_context.temp_path);
        let weak_store = self.weak_self.clone();
        background_spawn!("filesystem_store_unlink_index", async move {
            let Some(store) = weak_store.upgrade() else {
                return;
            };
            store.test_hooks.unlink_before_lock.wait_if_held().await;
            let write_guard = store.index_write.lock().await;
            // A newer write supersedes this invalidation, including a clean
            // shutdown write that completed before this task was scheduled.
            if store.index_generation.load(Ordering::Acquire) == generation
                && let Err(err) = fs::remove_file(&path).await
                && err.code != Code::NotFound
            {
                warn!(
                    ?path,
                    ?err,
                    "Failed to unlink stale persisted filesystem index"
                );
            }
            drop(write_guard);
            store.test_hooks.unlink_finished.wait_if_held().await;
        });
    }

    async fn write_index_from_map_snapshot(
        &self,
        cancel_epoch: Option<u64>,
    ) -> Result<Option<usize>, Error> {
        self.index_generation.fetch_add(1, Ordering::AcqRel);
        let is_bg_cancelled = || {
            cancel_epoch.is_some_and(|epoch| {
                self.shutdown_requested.load(Ordering::Acquire)
                    || self.mutation_epoch.load(Ordering::Acquire) != epoch
            })
        };
        if is_bg_cancelled() {
            return Ok(None);
        }
        let anchor_unix_s = system_time_to_unix_secs(self.anchor_time);
        // Capture before extracting paths: removals during extraction must
        // invalidate the snapshot even when shutdown disables epoch cancellation.
        let content_for_fingerprints = self.shared_context.content_path.clone();
        let fingerprints = spawn_blocking!("filesystem_store_snapshot_fingerprints", move || {
            capture_content_fingerprints(&content_for_fingerprints)
        })
        .await
        .err_tip(|| "Failed joining fingerprint capture")??;
        let snapshots = self.evicting_map.snapshot_entries_mru_to_lru();
        let mut to_persist = Vec::with_capacity(snapshots.len());
        for (idx, snap) in snapshots.into_iter().enumerate() {
            if idx.trailing_zeros() >= 12 && is_bg_cancelled() {
                return Ok(None);
            }
            let encoded = snap.data.get_encoded_file_path().read().await;
            if encoded.path_type != PathType::Content {
                continue;
            }
            let key = encoded.key.clone();
            let version = encoded.version;
            drop(encoded);
            let last_access_unix_s =
                anchor_unix_s.saturating_add(i64::from(snap.seconds_since_anchor));
            let inserted_at_unix_s = snap
                .data
                .inserted_at()
                .map_or(i64::MIN, system_time_to_unix_secs);
            to_persist.push(EntryToPersist {
                key,
                data_size: snap.data.data_size(),
                generation: snap.data.generation(),
                version,
                last_access_unix_s,
                inserted_at_unix_s,
            });
        }

        self.test_hooks.persist_after_snapshot.wait_if_held().await;
        let content_path = self.shared_context.content_path.clone();
        let temp_path = self.shared_context.temp_path.clone();
        let block_size = self.block_size;
        let next_gen = self.next_generation.load(Ordering::Acquire);
        let shutdown_requested = Arc::clone(&self.shutdown_requested);
        let mutation_epoch = Arc::clone(&self.mutation_epoch);
        spawn_blocking!("filesystem_store_write_index", move || {
            write_persisted_index_sync(
                &content_path,
                &temp_path,
                block_size,
                next_gen,
                to_persist,
                &fingerprints,
                || {
                    cancel_epoch.is_some_and(|epoch| {
                        shutdown_requested.load(Ordering::Acquire)
                            || mutation_epoch.load(Ordering::Acquire) != epoch
                    })
                },
            )
        })
        .await
        .err_tip(|| "Failed joining persisted-index write task")?
    }

    async fn persist_index_after_cold_scan(&self) {
        let _write_guard = self.index_write.lock().await;
        if !self.temp_dirs_writable || self.shutdown_requested.load(Ordering::Acquire) {
            return;
        }
        let epoch = self.mutation_epoch.load(Ordering::Acquire);
        match self.write_index_from_map_snapshot(Some(epoch)).await {
            Ok(Some(count)) => {
                info!(
                    content_path = %self.shared_context.content_path,
                    persisted_entries = count,
                    "Persisted filesystem store index after background directory scan"
                );
                // Publish first, then recheck in the global atomic order. A
                // mutation either observes true and unlinks, or this recheck
                // observes its epoch and invalidates the file.
                self.test_hooks.persist_before_live.wait_if_held().await;
                self.live_index_valid.store(true, Ordering::SeqCst);
                self.test_hooks.persist_after_live.wait_if_held().await;
                if self.shutdown_requested.load(Ordering::SeqCst)
                    || self.mutation_epoch.load(Ordering::SeqCst) != epoch
                {
                    self.live_index_valid.store(false, Ordering::SeqCst);
                    self.unlink_persisted_index(self.index_generation.load(Ordering::Acquire));
                }
            }
            Ok(None) => {
                debug!(
                    content_path = %self.shared_context.content_path,
                    "Cancelled post-cold-scan filesystem index write due to shutdown or mutation"
                );
            }
            Err(err) => {
                warn!(
                    content_path = %self.shared_context.content_path,
                    ?err,
                    "Failed persisting filesystem store index after background directory scan"
                );
            }
        }
    }

    async fn drain_pending_hydration(&self) {
        let pending_snap = self.persisted_snapshot.write().take();
        self.has_persisted_snapshot.store(false, Ordering::Release);
        let Some(snapshot) = pending_snap else {
            return;
        };
        let order = snapshot.hydration_order();
        for chunk in order.chunks(4_096) {
            let mut batch = Vec::with_capacity(chunk.len());
            let mut claimed_keys = Vec::with_capacity(chunk.len());
            for &slot in chunk {
                if !snapshot.try_claim_slot(slot) {
                    continue;
                }
                let discovered = slot_to_discovered_entry::<Fe>(
                    &snapshot,
                    slot,
                    self.block_size,
                    &self.shared_context,
                );
                let owned_key: StoreKey<'static> = discovered.0.clone().into();
                if self.startup_removed.lock().contains(&owned_key) {
                    discovered.1.unref().await;
                    continue;
                }
                claimed_keys.push((owned_key, Arc::clone(&discovered.1)));
                batch.push(discovered);
            }
            if !batch.is_empty() {
                self.evicting_map
                    .insert_discovered_batch(batch, compare_discovered_generations, true, false)
                    .await;
                for (key, candidate) in claimed_keys {
                    self.drop_hydrated_if_removed(&key, &candidate).await;
                }
            }
        }
    }

    /// Freezes `content_path` mutations and writes `{temp_path}/content.index`
    /// so the next startup skips directory and inode scanning.
    pub async fn persist_index_on_shutdown(&self) {
        let started = Instant::now();
        self.shutdown_requested.store(true, Ordering::SeqCst);

        self.wait_for_background_scan().await;
        self.wait_for_in_flight_promotions().await;
        if !self.cold_scan_tracker.completed.load(Ordering::Acquire) {
            info!(
                content_path = %self.shared_context.content_path,
                "Skipping persisted filesystem index save because cold background scan had not finished"
            );
            return;
        }
        if !self.temp_dirs_writable {
            return;
        }

        self.shared_context
            .content_mutation_gate
            .freeze_and_drain()
            .await;
        self.test_hooks.persist_after_freeze.wait_if_held().await;
        self.drain_pending_hydration().await;
        self.forget_startup_removed();
        let _write_guard = self.index_write.lock().await;
        if self.live_index_valid.load(Ordering::SeqCst) {
            info!(
                content_path = %self.shared_context.content_path,
                "Reusing live filesystem store index on shutdown"
            );
            return;
        }

        match self.write_index_from_map_snapshot(None).await {
            Ok(Some(count)) => {
                let next_gen = self.next_generation.load(Ordering::Acquire);
                info!(
                    content_path = %self.shared_context.content_path,
                    persisted_entries = count,
                    next_generation = next_gen,
                    elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "Persisted filesystem store index on clean shutdown"
                );
            }
            Ok(None) => {}
            Err(err) => {
                warn!(
                    content_path = %self.shared_context.content_path,
                    ?err,
                    "Failed persisting filesystem store index on shutdown"
                );
            }
        }
    }

    pub fn get_arc(&self) -> Option<Arc<Self>> {
        self.weak_self.upgrade()
    }

    /// Reserve a digest before it is populated so active action inputs cannot
    /// be evicted while they are being materialized.
    pub fn lease_digest(&self, digest: &DigestInfo) {
        let key: StoreKey<'static> = (*digest).into();
        self.evicting_map.lease_key(StoreKeyBorrow::from(key));
    }

    /// Release a batch of action-input leases and trim retained entries once.
    pub async fn release_digests(&self, digests: &[DigestInfo]) {
        self.evicting_map
            .release_keys(digests.iter().map(|digest| StoreKey::Digest(*digest)))
            .await;
    }

    fn get_and_update_generation(&self) -> Result<Generation, Error> {
        let assigned = self
            .next_generation
            .try_update(Ordering::AcqRel, Ordering::Acquire, |generation| {
                generation.checked_add(1)
            })
            .map(Generation::new)
            .map_err(|_| {
                make_err!(
                    Code::ResourceExhausted,
                    "Filesystem generation counter exhausted"
                )
            })?;
        let ceiling = self.generation_watermark_ceiling.load(Ordering::Acquire);
        if ceiling != 0 && assigned.inner() >= ceiling && self.temp_dirs_writable {
            let new_ceiling = assigned.inner().saturating_add(GENERATION_WATERMARK_STEP);
            if self
                .generation_watermark_ceiling
                .compare_exchange(ceiling, new_ceiling, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                let temp_path = self.shared_context.temp_path.clone();
                background_spawn!("filesystem_store_bump_watermark", async move {
                    if let Ok(Err(err)) =
                        spawn_blocking!("filesystem_store_write_watermark", move || {
                            write_generation_watermark_sync(&temp_path, new_ceiling)
                        })
                        .await
                    {
                        warn!(?err, "Failed persisting generation watermark ceiling");
                    }
                });
            }
        }
        Ok(assigned)
    }

    /// Path of the read-only executable (0o555) variant for `digest`.
    #[cfg(unix)]
    fn executable_variant_path(&self, digest: &DigestInfo) -> OsString {
        format!(
            "{}{EXECUTABLE_DIR_SUFFIX}/{DIGEST_FOLDER_V2}/{digest}",
            self.shared_context.content_path
        )
        .into()
    }

    /// Resolves the executable variant for many digests at once, batching the
    /// warm path's existence checks into a single dispatch.
    ///
    /// Every input file carrying the executable bit resolves through here, and
    /// in a toolchain-heavy input tree that is nearly all of them. The `stat(2)`
    /// this needs costs single-digit microseconds on tmpfs, while the permit
    /// acquisition and thread hop to dispatch one cost tens: asking per path
    /// spent ~4.6s per action on a 15k-file tree, and asking once for the tree
    /// spends ~37ms.
    ///
    /// A hit also counts as a use of the blob. The variant lives outside the
    /// eviction index, so a toolchain binary that every action hardlinks from
    /// its variant would otherwise never move in the LRU and be evicted as the
    /// coldest entry of a full store, taking its variant with it under the
    /// next action's batch. One batched lookup refreshes every hit's position.
    /// A variant whose blob is no longer indexed is reported `NotFound`, not
    /// handed out: the caller then fills the fast store again, which puts the
    /// blob back in the index so its next eviction deletes the variant too.
    pub async fn get_executable_hardlink_sources(
        &self,
        digests: &[DigestInfo],
    ) -> Vec<Result<OsString, Error>> {
        let hits = self.materialized_variants(digests).await;
        let hit_keys: Vec<StoreKey<'static>> = digests
            .iter()
            .zip(&hits)
            .filter(|(_, hit)| hit.is_some())
            .map(|(digest, _)| StoreKey::Digest(*digest))
            .collect();
        let mut indexed = vec![None; hit_keys.len()];
        if !hit_keys.is_empty() {
            self.ensure_keys_promoted(&hit_keys, true).await;
            self.evicting_map
                .sizes_for_keys(hit_keys.iter(), &mut indexed, false /* peek */)
                .await;
        }
        let mut indexed = indexed.into_iter();

        let mut tasks = Vec::with_capacity(digests.len());
        for (digest, hit) in digests.iter().copied().zip(hits) {
            let orphaned = hit.is_some() && indexed.next().flatten().is_none();
            tasks.push(async move {
                match hit {
                    Some(_) if orphaned => Err(make_err!(
                        Code::NotFound,
                        "{digest} has an executable variant on disk but no indexed blob; fill the fast store again"
                    )),
                    Some(path) => Ok(path),
                    None => self.get_executable_hardlink_source(&digest).await,
                }
            });
        }
        futures::stream::iter(tasks)
            .buffered(MAX_CONCURRENT_VARIANT_LOOKUPS)
            .collect()
            .await
    }

    /// Reports which digests already have an executable variant on disk, in one
    /// batched existence check.
    #[cfg(unix)]
    async fn materialized_variants(&self, digests: &[DigestInfo]) -> Vec<Option<OsString>> {
        let paths: Vec<OsString> = digests
            .iter()
            .map(|digest| self.executable_variant_path(digest))
            .collect();

        // Variants disabled and a failed batch are the same situation: nothing
        // is known to exist, so every digest takes the per-digest path, which
        // reports real errors per file.
        let exists = if self.executable_variants_enabled {
            fs::exists_many(paths.iter().map(Into::into).collect())
                .await
                .ok()
        } else {
            None
        }
        .unwrap_or_else(|| vec![false; paths.len()]);

        paths
            .into_iter()
            .zip(exists)
            .map(|(path, hit)| hit.then_some(path))
            .collect()
    }

    /// Non-unix never builds executable variants, so there is never one on disk
    /// to find and nothing to batch.
    #[cfg(not(unix))]
    async fn materialized_variants(&self, digests: &[DigestInfo]) -> Vec<Option<OsString>> {
        vec![None; digests.len()]
    }

    /// Returns the path to a private, read-only **executable** (0o555) copy of
    /// the blob for `digest`, creating it at most once. Callers **hardlink**
    /// the returned path into action input trees instead of copying the
    /// executable per action.
    ///
    /// Why this exists: a CAS blob is stored read-only **0o444** and shared
    /// across actions by hardlink, so it cannot carry the executable bit and
    /// must never be `chmod`'d (that mutates the shared inode — the #2347
    /// corruption class). Materializing an executable input therefore needs a
    /// separate 0o555 inode. Doing that copy *per action* opens a writable fd
    /// in the worker's hot path; under fork-heavy concurrency a child can
    /// inherit that fd and a concurrent `execve` of the executable then fails
    /// with `ETXTBSY` ("Text file busy", os error 26). Creating the 0o555 inode
    /// **once** — writer fd fsync'd and closed, then atomically renamed into
    /// place before the inode is ever hardlinked or executed — and hardlinking
    /// it thereafter keeps the per-action path hardlink-only.
    #[cfg(unix)]
    pub async fn get_executable_hardlink_source(
        &self,
        digest: &DigestInfo,
    ) -> Result<OsString, Error> {
        if !self.executable_variants_enabled {
            return Err(make_err!(
                Code::FailedPrecondition,
                "Executable hardlink sources are disabled because the startup wipe could not safely clear the read-only executable directory"
            ));
        }
        let variant_path = self.executable_variant_path(digest);

        // Fast path: the variant already exists, so the caller can hardlink it
        // with no writable fd anywhere in sight.
        if fs::metadata(&variant_path).await.is_ok() {
            return Ok(variant_path);
        }

        // Single-flight: at most one task ever opens a writable fd for this
        // variant, and the map entry remains bound to the same mutex until the
        // last waiter and any detached blocking copy have finished.
        let lock_handle = ExecutableLockHandle::acquire_from(&self.executable_locks, *digest);
        self.test_hooks.note_executable_lock_entering();
        let lock_guard = lock_handle.lock().await;
        self.test_hooks.note_executable_lock_acquired();

        // Re-check: another task may have constructed it while we waited.
        if fs::metadata(&variant_path).await.is_ok() {
            return Ok(variant_path);
        }

        let result = self
            .create_executable_variant(digest, &variant_path, lock_guard)
            .await;

        // The digest may have been evicted mid-copy: its eviction callback ran
        // before the rename published the variant, so nothing owns the file
        // anymore. This orphans the variant from eviction accounting, but the
        // race is rare enough (needs an eviction to land in the narrow window
        // between rename and this check, on a digest's first-ever variant
        // materialization) that it's a self-limiting leak, not a systemic one
        // — cheaper to log and let this action succeed with the still-valid
        // file than to fail an otherwise-successful action over it.
        if result.is_ok() && self.evicting_map.get(&digest.into()).await.is_none() {
            warn!(
                %digest,
                ?variant_path,
                "Digest evicted while materializing its executable variant; \
                 variant is now untracked by eviction accounting"
            );
        }

        result.map(|()| variant_path)
    }

    /// Non-unix has no executable bit and no `ETXTBSY`, so just hardlink the
    /// CAS blob directly.
    #[cfg(not(unix))]
    pub async fn get_executable_hardlink_source(
        &self,
        digest: &DigestInfo,
    ) -> Result<OsString, Error> {
        let file_entry = self.get_file_entry_for_digest(digest).await?;
        file_entry
            .get_file_path_locked(|p| async move { Ok(p) })
            .await
    }

    /// Materializes the 0o555 executable variant for `digest`. Moves
    /// `lock_guard` into the blocking copy task so an in-progress copy retains
    /// its exclusive claim until completion (and any failed `.tmp` cleanup)
    /// even if the async caller is cancelled.
    #[cfg(unix)]
    async fn create_executable_variant(
        &self,
        digest: &DigestInfo,
        variant_path: &OsStr,
        lock_guard: ExecutableLockGuard,
    ) -> Result<(), Error> {
        self.test_hooks
            .executable_variant_before_resolve
            .wait_if_held()
            .await;
        // Resolve the on-disk CAS blob (0o444) to copy from. Must be present in
        // this tier; callers populate the fast store first.
        let file_entry = self
            .get_file_entry_for_digest(digest)
            .await
            .err_tip(|| "Resolving CAS blob for executable variant")?;
        let src_path = file_entry
            .get_file_path_locked(|p| async move { Ok(p) })
            .await?;

        let variant_owned = variant_path.to_os_string();
        let mut temp_owned = variant_path.to_os_string();
        temp_owned.push(".tmp");
        let rename_fn = self.rename_fn;
        let test_hooks = self.test_hooks.clone();

        // All of this is blocking std::fs; run it off the async runtime. The
        // writable fd opened by `copy` is fully closed before the `rename`
        // publishes the inode, so no reachable hardlink of the variant ever has
        // an open writer. Moving `lock_guard` into this closure keeps the
        // digest locked until the blocking copy either publishes `<variant>`
        // or deletes its partial `<variant>.tmp`.
        let (result, _lock_guard) = spawn_blocking!(
            "filesystem_store_executable_variant",
            move || -> (Result<(), Error>, ExecutableLockGuard) {
                use std::os::unix::fs::PermissionsExt;
                let copy_result = (|| -> Result<(), Error> {
                    let cleanup_temp = RemoveTempOnFail(temp_owned.as_os_str());
                    test_hooks.note_executable_variant_copy();
                    std::fs::copy(&src_path, &temp_owned).map_err(|e| {
                        // `NotFound` can also be the variant directory. Only a
                        // source that is gone is a stale index entry, which the
                        // caller drops and reports as a miss.
                        let source_gone = e.kind() == std::io::ErrorKind::NotFound
                            && matches!(std::fs::exists(&src_path), Ok(false));
                        let code = if source_gone {
                            Code::NotFound
                        } else {
                            Code::Internal
                        };
                        make_err!(code, "executable-variant copy failed: {e:?}")
                    })?;
                    test_hooks
                        .executable_variant_after_copy
                        .wait_if_held_blocking();
                    if test_hooks.consume_executable_variant_after_copy_failure() {
                        return Err(make_err!(
                            Code::Internal,
                            "Injected executable-variant partway copy failure"
                        ));
                    }
                    std::fs::set_permissions(&temp_owned, std::fs::Permissions::from_mode(0o555))
                        .map_err(|e| {
                        make_err!(
                            Code::Internal,
                            "executable-variant chmod 0o555 failed: {e:?}"
                        )
                    })?;
                    // Belt-and-suspenders flush before publish. The `.exec`
                    // directory is cleared before executable variants are enabled,
                    // so durability is not needed across process restarts. The
                    // flush still ensures a published variant is complete for the
                    // current process. Non-macOS keeps the prior `sync_all`
                    // behavior; macOS uses plain `fsync(2)` (data handed to the
                    // device, no multi-ms `F_FULLFSYNC` device-cache drain), which
                    // covers kernel panics — the next writable startup wipe covers
                    // power loss.
                    let f = std::fs::File::open(&temp_owned).map_err(|e| {
                        make_err!(Code::Internal, "executable-variant reopen: {e:?}")
                    })?;
                    #[cfg(target_os = "macos")]
                    let flush_result = {
                        use std::os::fd::AsRawFd;
                        loop {
                            if unsafe { libc::fsync(f.as_raw_fd()) } == 0 {
                                break Ok(());
                            }
                            let err = std::io::Error::last_os_error();
                            if err.kind() != std::io::ErrorKind::Interrupted {
                                break Err(err);
                            }
                        }
                    };
                    #[cfg(not(target_os = "macos"))]
                    let flush_result = f.sync_all();
                    flush_result.map_err(|e| {
                        make_err!(Code::Internal, "executable-variant fsync: {e:?}")
                    })?;
                    drop(f);
                    rename_fn(temp_owned.as_os_str(), variant_owned.as_os_str()).map_err(|e| {
                        make_err!(Code::Internal, "executable-variant rename failed: {e:?}")
                    })?;
                    core::mem::forget(cleanup_temp);
                    Ok(())
                })();
                (copy_result, lock_guard)
            }
        )
        .await
        .err_tip(|| "executable-variant spawn_blocking join failed")?;
        if result.as_ref().is_err_and(|err| err.code == Code::NotFound) {
            // The caller populates the fast store and resolves again on
            // `NotFound`, which only fetches once the stale entry is gone.
            self.forget_entry_if_missing(digest, &file_entry).await;
        }
        result
    }

    /// Drops the index entry for `digest` when the file it names is no longer
    /// on disk, and reports whether it did.
    ///
    /// For a caller that used the blob's path and found nothing there. The
    /// index is what `has()` answers from, so `populate_fast_store` takes a
    /// blob with a stale entry for resident and never fetches it: every action
    /// that needs the blob then fails until the process restarts. With the
    /// entry gone the next populate fetches the blob again.
    pub async fn forget_if_missing(&self, digest: &DigestInfo) -> bool {
        let Some(entry) = self.evicting_map.get(&digest.into()).await else {
            return false;
        };
        self.forget_entry_if_missing(digest, &entry).await
    }

    async fn forget_entry_if_missing(&self, digest: &DigestInfo, entry: &Arc<Fe>) -> bool {
        // Looked at under the entry's path lock, which a rename of the file
        // takes for writing, and released before the removal, whose `unref()`
        // takes it too.
        let missing = entry
            .get_file_path_locked(|path| async move {
                Ok(matches!(
                    fs::metadata(&path).await,
                    Err(err) if err.code == Code::NotFound
                ))
            })
            .await
            .unwrap_or(false);
        if !missing {
            return false;
        }
        warn!(
            %digest,
            "Filesystem store map/disk divergence: the blob's file is gone, removing its entry so it is fetched again",
        );
        // Only this entry: one inserted since has a file of its own.
        self.evicting_map
            .remove_if(&digest.into(), |map_entry| Arc::ptr_eq(map_entry, entry))
            .await
    }

    pub async fn get_file_entry_for_digest(&self, digest: &DigestInfo) -> Result<Arc<Fe>, Error> {
        // Zero-digest blobs have no backing file on disk (FilesystemStore
        // never persists zero-byte content). The previous implementation
        // returned a synthetic FileEntry whose content_path did not exist,
        // which downstream callers would then try to hard_link from,
        // silently producing missing or empty output files in worker
        // execution directories. Return NotFound so callers are forced to
        // take the explicit zero-digest path (e.g. fs::create_file).
        if is_zero_digest(digest) {
            return Err(make_err!(
                Code::NotFound,
                "{digest} is a zero-digest; FilesystemStore does not persist zero-byte files. \
                 Callers must materialise empty files directly rather than going through get_file_entry_for_digest."
            ));
        }
        let key: StoreKey<'static> = (*digest).into();
        self.ensure_key_promoted(&key).await;
        self.evicting_map
            .get(&key)
            .await
            .ok_or_else(|| make_err!(Code::NotFound, "{digest} not found in filesystem store. This may indicate the file was evicted due to cache pressure. Consider increasing 'max_bytes' in your filesystem store's eviction_policy configuration."))
    }

    async fn update_file(
        self: Pin<&Self>,
        mut entry: Fe,
        mut temp_file: FileSlot,
        final_key: StoreKey<'static>,
        mut reader: DropCloserReadHalf,
        upload_size: UploadSizeInfo,
    ) -> Result<u64, Error> {
        let mut data_size = 0;
        loop {
            let mut data = reader
                .recv()
                .await
                .err_tip(|| "Failed to receive data in filesystem store")?;
            let data_len = data.len();
            if data_len == 0 {
                break; // EOF.
            }
            temp_file
                .write_all_buf(&mut data)
                .await
                .err_tip(|| "Failed to write data into filesystem store")?;
            data_size += data_len as u64;
        }

        upload_size.validate_size(data_size)?;
        let permit = if let Some(sem) = &self.write_semaphore {
            Some(sem.acquire().await.map_err(|err| {
                Error::from_std_err(Code::Internal, &err).append("Write semaphore closed")
            })?)
        } else {
            None
        };

        // tokio defers write errors to the next write or flush call, so without an explicit flush
        // the final write's failure is silently swallowed by `sync_all`, and a truncated file would
        // be renamed into the content path.
        temp_file
            .flush()
            .await
            .err_tip(|| "Failed to flush in filesystem store")?;
        self.flush_durably(&temp_file)
            .await
            .err_tip(|| "Failed to sync in filesystem store")?;

        drop(permit);

        if self.evict_page_cache {
            temp_file.advise_dontneed();
        }
        trace!(?temp_file, "Dropping file to update_file");
        drop(temp_file);

        *entry.data_size_mut() = data_size;
        self.emplace_file(final_key, Arc::new(entry)).await?;
        Ok(data_size)
    }

    async fn emplace_file(&self, key: StoreKey<'static>, entry: Arc<Fe>) -> Result<(), Error> {
        // Each generation owns a distinct content path. Publish the file before
        // inserting it into the map, so readers only observe completed renames.
        // A delayed unref of another generation cannot touch this file.
        // The cold-scan tracker records this generation before rename, so the
        // scan retires older on-disk files without a per-key directory walk.
        let evicting_map = self.evicting_map.clone();
        let cold_scan_tracker = self.cold_scan_tracker.clone();
        let rename_fn = self.rename_fn;
        let test_hooks = self.test_hooks.clone();
        let weak_store = self.weak_self.clone();

        // We need to guarantee that this will get to the end even if the parent future is dropped.
        // See: https://github.com/TraceMachina/nativelink/issues/495
        background_spawn!("filesystem_store_emplace_file", async move {
            // Sometimes we get files to emplace that are identical to the existing files
            // Due to the evict/remove/replace cycle taking some amount of time, we actually
            // want to drop these
            if check_duplicate_files(&evicting_map, &key, &entry).await? {
                evicting_map.record_duplicate(&entry, "byte_identical");
                return Ok(());
            }

            let shared_context = {
                let encoded_file_path = entry.get_encoded_file_path().read().await;
                encoded_file_path.shared_context.clone()
            };
            let Some(mutation_permit) = shared_context.content_mutation_gate.try_begin() else {
                return Err(make_err!(
                    Code::Unavailable,
                    "Filesystem store is shutting down"
                ));
            };

            let mut encoded_file_path = entry.get_encoded_file_path().write().await;

            // Held until the map insert below resolves, so a cold scan that
            // reads the renamed file in between does not retire it.
            let _live_emplace = weak_store.upgrade().map(|store| {
                let generation = entry.generation().inner();
                store.live_emplaced.lock().insert((key.clone(), generation));
                LiveEmplace {
                    store: weak_store.clone(),
                    key: key.clone(),
                    generation,
                }
            });

            let final_path = get_file_path_raw(
                &PathType::Content,
                encoded_file_path.shared_context.as_ref(),
                &key,
                encoded_file_path.generation,
                encoded_file_path.version,
            );

            let from_path = encoded_file_path.get_file_path();

            // Lock the blob down as read-only *before* it lands at its final
            // content path, so every hardlink of it (the worker directory cache
            // and `download_to_directory`) inherits an immutable, read-only
            // inode. This is what preserves the input-tree hermeticity contract
            // (actions cannot mutate their inputs) without a per-materialization
            // chmod walk, and it means callers must never `chmod` a hardlinked
            // blob — anything needing a different mode (e.g. an executable's +x
            // bit) must take a private copy. Content-addressed blobs are
            // write-once and replaced by `rename` rather than in-place writes,
            // and unlink only needs the *parent directory* to be writable, so a
            // read-only file mode is safe for both overwrite-by-rename and
            // eviction. Best-effort: a failure here (e.g. the temp file was
            // already evicted out from under us) must not abort the emplace.
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if let Err(err) =
                    fs::set_permissions(&from_path, std::fs::Permissions::from_mode(0o444)).await
                {
                    warn!(?err, ?from_path, "Failed to set CAS blob read-only");
                }
            }
            // Record the generation before rename so a concurrent cold scan that
            // observes the new filename cannot treat equality as stale and unref
            // the live file.
            cold_scan_tracker.record_superseded(&key, entry.generation().inner());
            let result = (rename_fn)(&from_path, &final_path).err_tip(|| {
                format!(
                    "Failed to rename temp file to final path {}",
                    final_path.display()
                )
            });

            if let Err(err) = result {
                error!(?err, ?from_path, ?final_path, "Failed to rename file",);
                // This entry was never visible in the map. Drop cleans up its
                // temporary file and the previous generation remains usable.
                return Err(err);
            }
            trace!(?key, "Finished emplace file");
            encoded_file_path.path_type = PathType::Content;
            encoded_file_path.key = key.clone();
            // Insertion can unref this entry immediately under cache pressure.
            drop(encoded_file_path);
            test_hooks.emplace_after_rename.wait_if_held().await;
            let (inserted, _) = evicting_map
                .insert_if(key.clone().into(), entry.clone(), |present, new| {
                    present.generation() < new.generation()
                })
                .await;
            let published_generation = entry.generation().inner();
            if let Some(store) = weak_store.upgrade() {
                store.note_mutation();
                if inserted {
                    store.clear_startup_removed(&key);
                    // Lower a racing remove() tombstone before `_live_emplace`
                    // drops, so a scan chunk that runs after this upload
                    // cannot retire the accepted file.
                    store.accept_published_generation(&key, published_generation);
                }
            }
            if !inserted {
                let same_generation = evicting_map
                    .get(&key)
                    .await
                    .is_some_and(|present| present.generation() == entry.generation());
                if same_generation {
                    // The cold scan already indexed this published file.
                    if let Some(store) = weak_store.upgrade() {
                        store.clear_startup_removed(&key);
                        store.accept_published_generation(&key, published_generation);
                    }
                } else {
                    // A newer upload completed first. Retire our unindexed content
                    // file too, so it cannot leak or reappear after a restart.
                    info!(%key, "Newer generation already emplaced, dropping");
                    evicting_map.record_duplicate(&entry, "generation_race");
                    entry.unref().await;
                }
            }
            drop(mutation_permit);
            Ok(())
        })
        .await
        .err_tip(|| "Failed to create spawn in filesystem store update_file")?
    }

    /// Makes `file`'s contents durable with `sync_all` semantics.
    ///
    /// On macOS the naive equivalent (`fcntl(F_FULLFSYNC)` per file) is a
    /// full device-cache flush that serializes at the device and dominates
    /// many-small-blob uploads, so the flush is split into the cheap
    /// per-file part (`fsync(2)`: push this file's pages to the device)
    /// and a device-wide cache drain shared with every concurrent upload
    /// via [`FlushCoalescer`]. Other platforms get their journal's group
    /// commit for free and keep plain `sync_all`.
    async fn flush_durably(&self, file: &FileSlot) -> Result<(), Error> {
        #[cfg(target_os = "macos")]
        {
            use std::os::fd::AsRawFd;
            let Some(flush_coalescer) = &self.flush_coalescer else {
                return file.as_ref().sync_all().await.map_err(Into::into);
            };
            // Dup the handle so the blocking task owns its own fd: if
            // this future is cancelled mid-await, the temp file's fd can
            // close and be reused, and an already-started blocking task
            // must never fsync an unrelated descriptor.
            let file_dup = file
                .as_ref()
                .try_clone()
                .await
                .err_tip(|| "Failed to dup fd for fsync in filesystem store")?
                .into_std()
                .await;
            // Deliberately NOT via `fs::call_with_permit`: the caller's
            // `FileSlot` already holds an open-file permit, so requiring a
            // second one here deadlocks when the semaphore is drained (the
            // exact scenario the #2051 regression test pins at one
            // permit). Concurrency is still bounded: every in-flight fsync
            // belongs to an upload holding a `FileSlot` permit.
            spawn_blocking!("filesystem_store_fsync", move || {
                loop {
                    if unsafe { libc::fsync(file_dup.as_raw_fd()) } == 0 {
                        return Ok(());
                    }
                    let err = std::io::Error::last_os_error();
                    // std's sync_all retries EINTR (cvt_r); match it.
                    if err.kind() != std::io::ErrorKind::Interrupted {
                        return Err(Error::from(err).append("fsync failed in filesystem store"));
                    }
                }
            })
            .await
            .err_tip(|| "Failed to join fsync task in filesystem store")??;
            flush_coalescer.commit().await
        }
        #[cfg(not(target_os = "macos"))]
        {
            file.as_ref().sync_all().await.map_err(Into::into)
        }
    }

    pub fn get_eviction_snapshot(&self) -> EvictionSnapshot {
        self.evicting_map.get_snapshot()
    }

    // Only for tests, so we can run check_duplicate_files
    pub fn get_evicting_map(&self) -> Arc<FsEvictingMap<'static, Fe>> {
        self.evicting_map.clone()
    }

    /// Returns the number of device-wide durability barriers issued by this
    /// store's macOS flush coalescer. Exposed so the integration test can pin
    /// the batching behavior rather than only checking data correctness.
    #[cfg(target_os = "macos")]
    pub fn full_flush_count_for_test(&self) -> Option<u64> {
        self.flush_coalescer
            .as_ref()
            .map(|coalescer| coalescer.full_flush_count.load(Ordering::Relaxed))
    }

    #[cfg(unix)]
    pub fn executable_lock_count_for_test(&self) -> usize {
        self.executable_locks.lock().len()
    }

    // Separated out so tests can use this
    pub async fn make_temp_file(
        &self,
        temp_key: StoreKey<'static>,
    ) -> Result<(Fe, FileSlot, OsString), Error> {
        let generation = self.get_and_update_generation()?;

        Fe::make_and_open_file(
            self.block_size,
            generation,
            EncodedFilePath {
                shared_context: self.shared_context.clone(),
                path_type: PathType::Temp,
                key: temp_key,
                generation,
                version: Version::V2,
            },
        )
        .await
    }
}

#[async_trait]
impl<Fe: FileEntry> StoreDriver for FilesystemStore<Fe> {
    async fn post_init(self: Arc<Self>) -> Result<(), Error> {
        Ok(())
    }

    async fn remove(self: Pin<&Self>, key: StoreKey<'_>) -> Result<bool, Error> {
        let owned_key = key.into_owned();
        let scan_active = self.cold_scan_tracker.active.load(Ordering::Acquire);
        self.record_startup_removed(owned_key.clone());
        let tombstone = self.next_generation.load(Ordering::Acquire);
        self.cold_scan_tracker
            .record_superseded(&owned_key, tombstone);
        let snapshot = self.persisted_snapshot.read().clone();
        let mut known_from_snapshot = false;
        if let Some(snapshot) = snapshot
            && let Some(slot) = snapshot.slot_for_key(&owned_key)
        {
            known_from_snapshot = true;
            if snapshot.try_claim_slot(slot) {
                let mut claimed_slots = ClaimedSlots::new(&snapshot);
                claimed_slots.push(slot);
                let discovered = slot_to_discovered_entry::<Fe>(
                    &snapshot,
                    slot,
                    self.block_size,
                    &self.shared_context,
                );
                // Unref directly instead of inserting into `evicting_map`:
                // `evicting_map.remove()` evicts before popping, so inserting
                // an unhydrated entry first can evict an unrelated live entry.
                discovered.1.unref().await;
                drop(claimed_slots);
                self.hydration_batch_notify.notify_waiters();
            }
        }
        self.note_mutation();
        let removed = self.evicting_map.remove(&owned_key).await;
        // During a cold scan a not-yet-indexed on-disk file is retired by the
        // tombstone rather than a per-key directory walk. During hydration a
        // key still only in the snapshot (possibly already claimed by the
        // hydrator) is the same: the caller removed it.
        Ok(removed || scan_active || known_from_snapshot)
    }

    async fn has_with_results(
        self: Pin<&Self>,
        keys: &[StoreKey<'_>],
        results: &mut [Option<u64>],
    ) -> Result<(), Error> {
        // Existence checks during a cold scan must not wait for the scan.
        // Reporting a not-yet-indexed entry as missing is safe: the client
        // re-uploads or re-executes, and `record_superseded` retires the older
        // file. Reads still wait via `ensure_key_promoted`.
        self.ensure_keys_promoted(keys, false).await;
        let own_keys = keys
            .iter()
            .map(|sk| sk.borrow().into_owned())
            .collect::<Vec<_>>();
        self.evicting_map
            .sizes_for_keys(own_keys.iter(), results, false /* peek */)
            .await;
        // We need to do a special pass to ensure our zero files exist.
        // If our results failed and the result was a zero file, we need to
        // create the file by spec.
        for (key, result) in keys.iter().zip(results.iter_mut()) {
            if result.is_some() || !is_zero_digest(key.borrow()) {
                continue;
            }
            let (mut tx, rx) = make_buf_channel_pair();
            let send_eof_result = tx.send_eof();
            self.update(key.borrow(), rx, UploadSizeInfo::ExactSize(0))
                .await
                .err_tip(|| format!("Failed to create zero file for key {}", key.as_str()))
                .merge(
                    send_eof_result
                        .err_tip(|| "Failed to send zero file EOF in filesystem store has"),
                )?;

            *result = Some(0);
        }
        Ok(())
    }

    async fn update(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        mut reader: DropCloserReadHalf,
        upload_size: UploadSizeInfo,
    ) -> Result<u64, Error> {
        if is_zero_digest(key.borrow()) {
            let size = reader.drain().await?;
            UploadSizeInfo::ExactSize(0).validate_size(size)?;
            upload_size.validate_size(size)?;
            return Ok(0);
        }

        let temp_key = make_temp_key(&key);

        // There's a possibility of deadlock here where we take all of the
        // file semaphores with make_and_open_file and the semaphores for
        // whatever is populating reader is exhasted on the threads that
        // have the FileSlots and not on those which can't.  To work around
        // this we don't take the FileSlot until there's something on the
        // reader available to know that the populator is active.
        reader.peek().await?;

        let (entry, temp_file, temp_full_path) = self.make_temp_file(temp_key).await?;

        self.update_file(entry, temp_file, key.into_owned(), reader, upload_size)
            .await
            .err_tip(|| {
                format!(
                    "While processing with temp file {}",
                    temp_full_path.display()
                )
            })
    }

    fn optimized_for(&self, optimization: StoreOptimizations) -> bool {
        matches!(
            optimization,
            StoreOptimizations::FileUpdates | StoreOptimizations::SubscribesToUpdateOneshot
        )
    }

    async fn update_oneshot(self: Pin<&Self>, key: StoreKey<'_>, data: Bytes) -> Result<(), Error> {
        if is_zero_digest(key.borrow()) {
            UploadSizeInfo::ExactSize(0).validate_size(data.len() as u64)?;
            return Ok(());
        }

        let temp_key = make_temp_key(&key);
        let (mut entry, mut temp_file, temp_full_path) = self
            .make_temp_file(temp_key)
            .await
            .err_tip(|| "Failed to create temp file in filesystem store update_oneshot")?;

        // Write directly without channel overhead
        if !data.is_empty() {
            temp_file
                .write_all(&data)
                .await
                .err_tip(|| format!("Failed to write data to {}", temp_full_path.display()))?;
        }

        let _permit = if let Some(sem) = &self.write_semaphore {
            Some(sem.acquire().await.map_err(|err| {
                Error::from_std_err(Code::Internal, &err).append("Write semaphore closed")
            })?)
        } else {
            None
        };

        // See comment in `update_file` above.
        temp_file
            .flush()
            .await
            .err_tip(|| "Failed to flush in filesystem store update_oneshot")?;
        self.flush_durably(&temp_file)
            .await
            .err_tip(|| "Failed to sync in filesystem store update_oneshot")?;

        drop(_permit);

        if self.evict_page_cache {
            temp_file.advise_dontneed();
        }
        drop(temp_file);

        *entry.data_size_mut() = data.len() as u64;
        self.emplace_file(key.into_owned(), Arc::new(entry)).await
    }

    async fn update_with_whole_file(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        path: OsString,
        mut file: FileSlot,
        upload_size: UploadSizeInfo,
    ) -> Result<(u64, Option<FileSlot>), Error> {
        file.flush()
            .await
            .err_tip(|| "Flushing whole-file upload before checking its size")?;
        let file_size = file
            .as_ref()
            .metadata()
            .await
            .err_tip(|| format!("While reading metadata for {}", path.display()))?
            .len();
        upload_size.validate_size(file_size)?;
        if is_zero_digest(key.borrow()) {
            UploadSizeInfo::ExactSize(0).validate_size(file_size)?;
            // Empty CAS blobs are implicit; ordinary empty values still need a file.
            return Ok((0, None));
        }
        let generation = self.get_and_update_generation()?;
        let entry = Fe::create(
            file_size,
            self.block_size,
            generation,
            RwLock::new(EncodedFilePath {
                shared_context: self.shared_context.clone(),
                path_type: PathType::Custom(path),
                key: key.borrow().into_owned(),
                generation,
                version: Version::V2,
            }),
        );
        // We are done with the file, if we hold a reference to the file here, it could
        // result in a deadlock if `emplace_file()` also needs file descriptors.
        trace!(?file, "Dropping file to to update_with_whole_file");
        if self.evict_page_cache {
            file.advise_dontneed();
        }
        drop(file);
        self.emplace_file(key.into_owned(), Arc::new(entry))
            .await
            .err_tip(|| "Could not move file into store in upload_file_to_store, maybe dest is on different volume?")?;
        return Ok((file_size, None));
    }

    async fn get_part(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        if is_zero_digest(key.borrow()) {
            self.has(key.borrow())
                .await
                .err_tip(|| "Failed to check if zero digest exists in filesystem store")?;
            writer
                .send_eof()
                .err_tip(|| "Failed to send zero EOF in filesystem store get_part")?;
            return Ok(());
        }
        let owned_key = key.into_owned();
        self.ensure_key_promoted(&owned_key).await;
        let entry = self.evicting_map.get(&owned_key).await.ok_or_else(|| {
            make_err!(
                Code::NotFound,
                "{} not found in filesystem store here",
                owned_key.as_str()
            )
        })?;
        let read_limit = length.unwrap_or(u64::MAX);
        let mut temp_file = match entry.read_file_part(offset, read_limit).await {
            Ok(file) => file,
            Err(err) => {
                // If the file is not found, we need to remove it from the eviction map.
                if err.code == Code::NotFound {
                    // Map said the file was present but `open()` hit ENOENT.
                    // Self-heals: we remove the stale entry below and a
                    // fast/slow caller re-populates from the slow store, so
                    // this is a recoverable warn, not a fatal error.
                    warn!(
                        ?err,
                        key = ?owned_key,
                        "Filesystem store map/disk divergence: removing entry; reader will fall through to slow store",
                    );
                    self.evicting_map
                        .remove_if(&owned_key, |map_entry| Arc::ptr_eq(map_entry, &entry))
                        .await;
                }
                return Err(err);
            }
        };

        loop {
            let mut buf = BytesMut::with_capacity(self.read_buffer_size);
            temp_file
                .read_buf(&mut buf)
                .await
                .err_tip(|| "Failed to read data in filesystem store")?;
            if buf.is_empty() {
                break; // EOF.
            }
            writer
                .send(buf.freeze())
                .await
                .err_tip(|| "Failed to send chunk in filesystem store get_part")?;
        }
        if self.evict_page_cache {
            temp_file.get_ref().advise_dontneed();
        }
        writer
            .send_eof()
            .err_tip(|| "Filed to send EOF in filesystem store get_part")?;

        Ok(())
    }

    fn inner_store(&self, _digest: Option<StoreKey>) -> &dyn StoreDriver {
        self
    }

    fn as_any<'a>(&'a self) -> &'a (dyn core::any::Any + Sync + Send + 'static) {
        self
    }

    fn as_any_arc(self: Arc<Self>) -> Arc<dyn core::any::Any + Sync + Send + 'static> {
        self
    }

    fn register_health(self: Arc<Self>, registry: &mut HealthRegistryBuilder) {
        registry.register_indicator(self);
    }

    fn enable_cache_size_metrics(&self, attrs: &[opentelemetry::KeyValue]) -> bool {
        self.evicting_map.enable_cache_size_metrics(attrs.to_vec());
        true
    }

    fn register_remove_callback(self: Arc<Self>, callback: RemoveCallback) -> Result<(), Error> {
        self.evicting_map
            .add_remove_callback(RemoveCallbackHolder::new(callback));
        Ok(())
    }
}

#[async_trait]
impl<Fe: FileEntry> HealthStatusIndicator for FilesystemStore<Fe> {
    fn get_name(&self) -> &'static str {
        "FilesystemStore"
    }

    /// Lightweight probe: `stat()` the `content_path` directory. No
    /// write-semaphore / eviction-map contention with production
    /// traffic, and bounded so a hung NFS / EBS mount can't wedge the
    /// indicator.
    async fn check_health(&self, _namespace: Cow<'static, str>) -> HealthStatus {
        const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

        let content_path = &self.shared_context.content_path;
        let stat = tokio::fs::metadata(&content_path);
        match timeout(HEALTH_PROBE_TIMEOUT, stat).await {
            Ok(Ok(meta)) if meta.is_dir() => {
                if self.cold_scan_failed.load(Ordering::Acquire) {
                    return HealthStatus::new_failed(
                        self,
                        "Filesystem store background directory scan failed; some on-disk entries are untracked".into(),
                    );
                }
                HealthStatus::new_ok(self, "FilesystemStore::check_health: ok".into())
            }
            Ok(Ok(_)) => HealthStatus::new_failed(
                self,
                format!(
                    "FilesystemStore::check_health: content_path {content_path} is not a directory"
                )
                .into(),
            ),
            Ok(Err(e)) => {
                warn!(
                    ?e,
                    %content_path,
                    "FilesystemStore::check_health: stat errored",
                );
                HealthStatus::new_failed(
                    self,
                    format!("FilesystemStore::check_health: stat errored: {e}").into(),
                )
            }
            Err(_) => {
                warn!(
                    %content_path,
                    timeout_secs = HEALTH_PROBE_TIMEOUT.as_secs(),
                    "FilesystemStore::check_health: stat timed out",
                );
                HealthStatus::Timeout {
                    struct_name: self.struct_name(),
                }
            }
        }
    }
}
