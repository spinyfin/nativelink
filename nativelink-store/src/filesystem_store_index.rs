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

//! Persisted clean-shutdown index and monotonic generation watermark for [`super::FilesystemStore`].

use core::cmp;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use nativelink_error::{Code, Error, make_err};
use nativelink_util::common::DigestInfo;
use nativelink_util::store_trait::StoreKey;
use tracing::warn;

use crate::filesystem_store::{
    DIGEST_FOLDER_V1, DIGEST_FOLDER_V2, Generation, STR_FOLDER_V1, STR_FOLDER_V2, Version,
};

pub(crate) const PERSISTED_INDEX_FILE: &str = "content.index";
const PERSISTED_INDEX_TMP_FILE: &str = "content.index.tmp";
const GENERATION_WATERMARK_FILE: &str = "generation.watermark";
const GENERATION_WATERMARK_TMP_FILE: &str = "generation.watermark.tmp";
const MAGIC: [u8; 8] = *b"NLFSIDX1";
const IO_BUFFER_BYTES: usize = 1024 * 1024;
/// Step size for persisted generation leases during cold background scans.
pub(crate) const GENERATION_WATERMARK_STEP: u64 = 1_048_576;
/// Unix timestamp for `2020-01-01T00:00:00Z`, used to keep clock-seeded
/// background-scan generations compact while far above legacy `0..` counters.
const EPOCH_2020_UNIX_SECS: u64 = 1_577_836_800;
const MIN_BACKGROUND_GENERATION_FLOOR: u64 = 1_u64 << 40;
/// Each string record is at least a 4-byte length plus a 37-byte tail.
const STRING_RECORD_OVERHEAD: u64 = 4 + 37;
const INDEX_CHECKSUM_LEN: u64 = 32;
const MAX_STRING_KEY_LEN: usize = 1024 * 1024;

const FINGERPRINT_SUBDIRS: [&str; 5] = [
    "",
    DIGEST_FOLDER_V2,
    STR_FOLDER_V2,
    DIGEST_FOLDER_V1,
    STR_FOLDER_V1,
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct DirFingerprint {
    exists: u8,
    dev: u64,
    ino: u64,
    size: u64,
    mtime_sec: i64,
    mtime_nsec: i64,
    ctime_sec: i64,
    ctime_nsec: i64,
}

impl DirFingerprint {
    fn capture(path: &Path) -> Result<Self, std::io::Error> {
        let meta = match fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(err) => return Err(err),
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(Self {
                exists: 1,
                dev: meta.dev(),
                ino: meta.ino(),
                size: meta.size(),
                mtime_sec: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
                ctime_sec: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
            })
        }
        #[cfg(not(unix))]
        {
            let (mtime_sec, mtime_nsec) = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map_or((0, 0), |d| {
                    (
                        i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
                        i64::from(d.subsec_nanos()),
                    )
                });
            Ok(Self {
                exists: 1,
                dev: 0,
                ino: 0,
                size: meta.len(),
                mtime_sec,
                mtime_nsec,
                ctime_sec: mtime_sec,
                ctime_nsec: mtime_nsec,
            })
        }
    }

    fn to_bytes(self) -> [u8; 64] {
        let mut out = [0_u8; 64];
        out[0] = self.exists;
        out[8..16].copy_from_slice(&self.dev.to_le_bytes());
        out[16..24].copy_from_slice(&self.ino.to_le_bytes());
        out[24..32].copy_from_slice(&self.size.to_le_bytes());
        out[32..40].copy_from_slice(&self.mtime_sec.to_le_bytes());
        out[40..48].copy_from_slice(&self.mtime_nsec.to_le_bytes());
        out[48..56].copy_from_slice(&self.ctime_sec.to_le_bytes());
        out[56..64].copy_from_slice(&self.ctime_nsec.to_le_bytes());
        out
    }

    fn from_bytes(buf: &[u8; 64]) -> Self {
        Self {
            exists: buf[0],
            dev: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            ino: u64::from_le_bytes(buf[16..24].try_into().unwrap()),
            size: u64::from_le_bytes(buf[24..32].try_into().unwrap()),
            mtime_sec: i64::from_le_bytes(buf[32..40].try_into().unwrap()),
            mtime_nsec: i64::from_le_bytes(buf[40..48].try_into().unwrap()),
            ctime_sec: i64::from_le_bytes(buf[48..56].try_into().unwrap()),
            ctime_nsec: i64::from_le_bytes(buf[56..64].try_into().unwrap()),
        }
    }
}

fn capture_content_fingerprints(content_path: &str) -> Result<[DirFingerprint; 5], std::io::Error> {
    let mut out = [DirFingerprint::default(); 5];
    for (idx, sub) in FINGERPRINT_SUBDIRS.iter().enumerate() {
        let dir = if sub.is_empty() {
            content_path.to_string()
        } else {
            format!("{content_path}/{sub}")
        };
        out[idx] = DirFingerprint::capture(Path::new(&dir))?;
    }
    Ok(out)
}

pub(crate) const fn version_to_u8(version: Version) -> u8 {
    match version {
        Version::Flat => 0,
        Version::V1 => 1,
        Version::V2 => 2,
    }
}

pub(crate) const fn version_from_u8(raw: u8) -> Option<Version> {
    match raw {
        0 => Some(Version::Flat),
        1 => Some(Version::V1),
        2 => Some(Version::V2),
        _ => None,
    }
}

pub(crate) fn system_time_to_unix_secs(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(dur) => i64::try_from(dur.as_secs()).unwrap_or(i64::MAX),
        Err(err) => -i64::try_from(err.duration().as_secs()).unwrap_or(i64::MAX),
    }
}

pub(crate) fn unix_secs_to_system_time(secs: i64) -> Option<SystemTime> {
    if secs == i64::MIN {
        return None;
    }
    if secs >= 0 {
        UNIX_EPOCH.checked_add(Duration::from_secs(secs.cast_unsigned()))
    } else {
        UNIX_EPOCH.checked_sub(Duration::from_secs(secs.unsigned_abs()))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PersistedDigestRecord {
    pub packed_hash: [u8; 32],
    pub digest_size: u64,
    pub data_size: u64,
    pub generation: u64,
    pub last_access_unix_s: i64,
    pub inserted_at_unix_s: i64,
    pub lru_order: u32,
    pub version: u8,
}

impl PersistedDigestRecord {
    const SERIALIZED_LEN: usize = 77;

    fn to_bytes(self) -> [u8; Self::SERIALIZED_LEN] {
        let mut out = [0_u8; Self::SERIALIZED_LEN];
        out[0..32].copy_from_slice(&self.packed_hash);
        out[32..40].copy_from_slice(&self.digest_size.to_le_bytes());
        out[40..48].copy_from_slice(&self.data_size.to_le_bytes());
        out[48..56].copy_from_slice(&self.generation.to_le_bytes());
        out[56..64].copy_from_slice(&self.last_access_unix_s.to_le_bytes());
        out[64..72].copy_from_slice(&self.inserted_at_unix_s.to_le_bytes());
        out[72..76].copy_from_slice(&self.lru_order.to_le_bytes());
        out[76] = self.version;
        out
    }

    fn from_bytes(buf: &[u8; Self::SERIALIZED_LEN]) -> Result<Self, Error> {
        let version = buf[76];
        if version_from_u8(version).is_none() {
            return Err(make_err!(
                Code::InvalidArgument,
                "Invalid version byte {version} in persisted filesystem index"
            ));
        }
        Ok(Self {
            packed_hash: buf[0..32].try_into().unwrap(),
            digest_size: u64::from_le_bytes(buf[32..40].try_into().unwrap()),
            data_size: u64::from_le_bytes(buf[40..48].try_into().unwrap()),
            generation: u64::from_le_bytes(buf[48..56].try_into().unwrap()),
            last_access_unix_s: i64::from_le_bytes(buf[56..64].try_into().unwrap()),
            inserted_at_unix_s: i64::from_le_bytes(buf[64..72].try_into().unwrap()),
            lru_order: u32::from_le_bytes(buf[72..76].try_into().unwrap()),
            version,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PersistedStringRecord {
    pub key: String,
    pub data_size: u64,
    pub generation: u64,
    pub last_access_unix_s: i64,
    pub inserted_at_unix_s: i64,
    pub lru_order: u32,
    pub version: u8,
}

#[derive(Debug)]
pub(crate) struct EntryToPersist {
    pub key: StoreKey<'static>,
    pub data_size: u64,
    pub generation: Generation,
    pub version: Version,
    pub last_access_unix_s: i64,
    pub inserted_at_unix_s: i64,
}

#[derive(Debug)]
pub(crate) struct LoadedPersistedIndex {
    pub next_generation: Generation,
    anchor_unix_s: i64,
    pub digest_records: Vec<PersistedDigestRecord>,
    pub string_records: Vec<PersistedStringRecord>,
}

impl LoadedPersistedIndex {
    pub(crate) const fn total_entries(&self) -> usize {
        self.digest_records.len() + self.string_records.len()
    }

    pub(crate) fn into_snapshot(self) -> PersistedSnapshot {
        let digest_words = self.digest_records.len().div_ceil(64);
        let string_words = self.string_records.len().div_ceil(64);
        PersistedSnapshot {
            anchor_unix_s: self.anchor_unix_s,
            digest_records: self.digest_records,
            digest_consumed: (0..digest_words).map(|_| AtomicU64::new(0)).collect(),
            string_records: self.string_records,
            string_consumed: (0..string_words).map(|_| AtomicU64::new(0)).collect(),
            digest_finished: (0..digest_words).map(|_| AtomicU64::new(0)).collect(),
            string_finished: (0..string_words).map(|_| AtomicU64::new(0)).collect(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum HydrationSlot {
    Digest(usize),
    String(usize),
}

#[derive(Debug)]
pub(crate) struct PersistedSnapshot {
    anchor_unix_s: i64,
    pub digest_records: Vec<PersistedDigestRecord>,
    digest_consumed: Vec<AtomicU64>,
    pub string_records: Vec<PersistedStringRecord>,
    string_consumed: Vec<AtomicU64>,
    /// A claimed slot is finished once the batch that claimed it has inserted
    /// (or discarded) its entry, whether or not the entry survived eviction.
    digest_finished: Vec<AtomicU64>,
    string_finished: Vec<AtomicU64>,
}

impl PersistedSnapshot {
    pub(crate) fn seconds_since_anchor(&self, last_access_unix_s: i64) -> i32 {
        let delta = last_access_unix_s.saturating_sub(self.anchor_unix_s).min(0);
        i32::try_from(delta).unwrap_or(i32::MIN)
    }

    pub(crate) fn is_slot_consumed(&self, slot: HydrationSlot) -> bool {
        match slot {
            HydrationSlot::Digest(idx) => {
                let word = idx / 64;
                let bit = 1_u64 << (idx % 64);
                (self.digest_consumed[word].load(Ordering::Acquire) & bit) != 0
            }
            HydrationSlot::String(idx) => {
                let word = idx / 64;
                let bit = 1_u64 << (idx % 64);
                (self.string_consumed[word].load(Ordering::Acquire) & bit) != 0
            }
        }
    }

    /// Records that the batch that claimed `slot` has finished with it.
    pub(crate) fn mark_slot_finished(&self, slot: HydrationSlot) {
        match slot {
            HydrationSlot::Digest(idx) => {
                self.digest_finished[idx / 64].fetch_or(1_u64 << (idx % 64), Ordering::AcqRel);
            }
            HydrationSlot::String(idx) => {
                self.string_finished[idx / 64].fetch_or(1_u64 << (idx % 64), Ordering::AcqRel);
            }
        }
    }

    pub(crate) fn is_slot_finished(&self, slot: HydrationSlot) -> bool {
        let (word, bit) = match slot {
            HydrationSlot::Digest(idx) => (&self.digest_finished[idx / 64], idx % 64),
            HydrationSlot::String(idx) => (&self.string_finished[idx / 64], idx % 64),
        };
        (word.load(Ordering::Acquire) & (1_u64 << bit)) != 0
    }

    pub(crate) fn slot_for_key(&self, key: &StoreKey<'_>) -> Option<HydrationSlot> {
        match key {
            StoreKey::Digest(digest) => {
                let target = (**digest.packed_hash(), digest.size_bytes());
                let idx = self
                    .digest_records
                    .binary_search_by(|rec| (rec.packed_hash, rec.digest_size).cmp(&target))
                    .ok()?;
                Some(HydrationSlot::Digest(idx))
            }
            StoreKey::Str(s) => {
                let idx = self
                    .string_records
                    .binary_search_by(|rec| rec.key.as_str().cmp(s.as_ref()))
                    .ok()?;
                Some(HydrationSlot::String(idx))
            }
        }
    }

    pub(crate) fn lookup_key(&self, key: &StoreKey<'_>) -> Option<HydrationSlot> {
        let slot = self.slot_for_key(key)?;
        if self.is_slot_consumed(slot) {
            return None;
        }
        Some(slot)
    }

    /// Atomically claims `slot` for insert. Returns `true` only for the caller
    /// that flipped the consumed bit from 0 to 1.
    pub(crate) fn try_claim_slot(&self, slot: HydrationSlot) -> bool {
        match slot {
            HydrationSlot::Digest(idx) => {
                let word = idx / 64;
                let bit = 1_u64 << (idx % 64);
                let old = self.digest_consumed[word].fetch_or(bit, Ordering::AcqRel);
                (old & bit) == 0
            }
            HydrationSlot::String(idx) => {
                let word = idx / 64;
                let bit = 1_u64 << (idx % 64);
                let old = self.string_consumed[word].fetch_or(bit, Ordering::AcqRel);
                (old & bit) == 0
            }
        }
    }

    /// Returns all slots ordered from MRU (`lru_order = 0`) to LRU (`N - 1`).
    pub(crate) fn hydration_order(&self) -> Vec<HydrationSlot> {
        let total = self.digest_records.len() + self.string_records.len();
        let mut ordered = Vec::with_capacity(total);
        for (idx, rec) in self.digest_records.iter().enumerate() {
            ordered.push((rec.lru_order, HydrationSlot::Digest(idx)));
        }
        for (idx, rec) in self.string_records.iter().enumerate() {
            ordered.push((rec.lru_order, HydrationSlot::String(idx)));
        }
        ordered.sort_unstable_by_key(|(order, _)| *order);
        ordered.into_iter().map(|(_, slot)| slot).collect()
    }
}

struct HashingWriter<W> {
    inner: W,
    hasher: blake3::Hasher,
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

struct HashingReader<R> {
    inner: R,
    hasher: blake3::Hasher,
    bytes_read: u64,
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(&buf[..n]);
        self.bytes_read = self.bytes_read.saturating_add(n as u64);
        Ok(n)
    }
}

pub(crate) fn write_persisted_index_sync(
    content_path: &str,
    temp_path: &str,
    block_size: u64,
    next_generation: u64,
    entries_mru_to_lru: Vec<EntryToPersist>,
    is_cancelled: impl Fn() -> bool,
) -> Result<Option<usize>, Error> {
    if content_path == temp_path {
        return Err(make_err!(
            Code::InvalidArgument,
            "Refusing to persist filesystem index when temp_path equals content_path"
        ));
    }
    if is_cancelled() {
        return Ok(None);
    }

    let fingerprints = capture_content_fingerprints(content_path)
        .map_err(|e| Error::from(e).append("Failed capturing content directory fingerprints"))?;

    let total_count = entries_mru_to_lru.len();
    let mut digests = Vec::with_capacity(total_count);
    let mut strings = Vec::new();

    for (rank, item) in entries_mru_to_lru.into_iter().enumerate() {
        if rank.trailing_zeros() >= 12 && is_cancelled() {
            return Ok(None);
        }
        let lru_order = u32::try_from(rank).unwrap_or(u32::MAX);
        let version = version_to_u8(item.version);
        match item.key {
            StoreKey::Digest(digest) => {
                digests.push(PersistedDigestRecord {
                    packed_hash: **digest.packed_hash(),
                    digest_size: digest.size_bytes(),
                    data_size: item.data_size,
                    generation: item.generation.inner(),
                    last_access_unix_s: item.last_access_unix_s,
                    inserted_at_unix_s: item.inserted_at_unix_s,
                    lru_order,
                    version,
                });
            }
            StoreKey::Str(s) => {
                strings.push(PersistedStringRecord {
                    key: s.into_owned(),
                    data_size: item.data_size,
                    generation: item.generation.inner(),
                    last_access_unix_s: item.last_access_unix_s,
                    inserted_at_unix_s: item.inserted_at_unix_s,
                    lru_order,
                    version,
                });
            }
        }
    }

    if is_cancelled() {
        return Ok(None);
    }
    digests.sort_unstable_by(|a, b| {
        (a.packed_hash, a.digest_size).cmp(&(b.packed_hash, b.digest_size))
    });
    if is_cancelled() {
        return Ok(None);
    }
    strings.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    if is_cancelled() {
        return Ok(None);
    }

    let tmp_file_path = format!("{temp_path}/{PERSISTED_INDEX_TMP_FILE}");
    let final_file_path = format!("{temp_path}/{PERSISTED_INDEX_FILE}");
    let raw_file = File::create(&tmp_file_path)
        .map_err(|e| Error::from(e).append(format!("Failed creating {tmp_file_path}")))?;
    let mut writer = HashingWriter {
        inner: BufWriter::with_capacity(IO_BUFFER_BYTES, raw_file),
        hasher: blake3::Hasher::new(),
    };

    writer
        .write_all(&MAGIC)
        .and_then(|()| writer.write_all(&block_size.to_le_bytes()))
        .and_then(|()| writer.write_all(&next_generation.to_le_bytes()))
        .and_then(|()| {
            for fp in &fingerprints {
                writer.write_all(&fp.to_bytes())?;
            }
            Ok(())
        })
        .and_then(|()| writer.write_all(&(digests.len() as u64).to_le_bytes()))
        .and_then(|()| writer.write_all(&(strings.len() as u64).to_le_bytes()))
        .map_err(|e| Error::from(e).append("Failed writing persisted index header"))?;

    for (idx, rec) in digests.iter().enumerate() {
        if idx.trailing_zeros() >= 12 && is_cancelled() {
            drop(writer);
            drop(fs::remove_file(&tmp_file_path));
            return Ok(None);
        }
        writer
            .write_all(&rec.to_bytes())
            .map_err(|e| Error::from(e).append("Failed writing persisted digest record"))?;
    }
    for (idx, rec) in strings.iter().enumerate() {
        if idx.trailing_zeros() >= 12 && is_cancelled() {
            drop(writer);
            drop(fs::remove_file(&tmp_file_path));
            return Ok(None);
        }
        let key_bytes = rec.key.as_bytes();
        let key_len = u32::try_from(key_bytes.len()).map_err(|_| {
            make_err!(
                Code::InvalidArgument,
                "String key exceeds u32::MAX bytes in persisted index"
            )
        })?;
        writer
            .write_all(&key_len.to_le_bytes())
            .and_then(|()| writer.write_all(key_bytes))
            .and_then(|()| writer.write_all(&rec.data_size.to_le_bytes()))
            .and_then(|()| writer.write_all(&rec.generation.to_le_bytes()))
            .and_then(|()| writer.write_all(&rec.last_access_unix_s.to_le_bytes()))
            .and_then(|()| writer.write_all(&rec.inserted_at_unix_s.to_le_bytes()))
            .and_then(|()| writer.write_all(&rec.lru_order.to_le_bytes()))
            .and_then(|()| writer.write_all(&[rec.version]))
            .map_err(|e| Error::from(e).append("Failed writing persisted string record"))?;
    }

    if is_cancelled() {
        drop(writer);
        drop(fs::remove_file(&tmp_file_path));
        return Ok(None);
    }

    let digest_checksum = *writer.hasher.finalize().as_bytes();
    let mut buf_writer = writer.inner;
    buf_writer
        .write_all(&digest_checksum)
        .and_then(|()| buf_writer.flush())
        .map_err(|e| Error::from(e).append("Failed flushing persisted index"))?;
    let file = buf_writer.into_inner().map_err(|e| {
        Error::from(e.into_error()).append("Failed finalizing persisted index buffer")
    })?;
    if is_cancelled() {
        drop(file);
        drop(fs::remove_file(&tmp_file_path));
        return Ok(None);
    }
    file.sync_all()
        .map_err(|e| Error::from(e).append("Failed syncing persisted index"))?;
    drop(file);

    if is_cancelled() {
        drop(fs::remove_file(&tmp_file_path));
        return Ok(None);
    }

    // Confirm content directories did not change while writing.
    let after_fingerprints = capture_content_fingerprints(content_path)
        .map_err(|e| Error::from(e).append("Failed re-checking content fingerprints"))?;
    if fingerprints != after_fingerprints {
        drop(fs::remove_file(&tmp_file_path));
        return Err(make_err!(
            Code::Aborted,
            "Content directory changed while persisting filesystem index"
        ));
    }

    fs::rename(&tmp_file_path, &final_file_path).map_err(|e| {
        Error::from(e).append(format!(
            "Failed renaming {tmp_file_path} to {final_file_path}"
        ))
    })?;
    if let Err(err) = write_generation_watermark_sync(temp_path, next_generation) {
        warn!(%temp_path, ?err, "Failed persisting generation watermark after index write");
    }
    Ok(Some(total_count))
}

pub(crate) fn try_load_persisted_index_sync(
    content_path: &str,
    temp_path: &str,
    expected_block_size: u64,
    anchor_time: SystemTime,
) -> Option<LoadedPersistedIndex> {
    let index_path = format!("{temp_path}/{PERSISTED_INDEX_FILE}");
    let file = match File::open(&index_path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return None,
        Err(err) => {
            warn!(%index_path, ?err, "Failed opening persisted filesystem index; falling back to scan");
            drop(fs::remove_file(&index_path));
            return None;
        }
    };
    // Consume the snapshot on open so any subsequent mutation or crash can
    // never observe a stale persisted index.
    drop(fs::remove_file(&index_path));

    match load_from_open_file(file, content_path, expected_block_size, anchor_time) {
        Ok(loaded) => Some(loaded),
        Err(err) => {
            warn!(
                %content_path,
                ?err,
                "Discarding invalid or stale persisted filesystem index; falling back to directory scan"
            );
            None
        }
    }
}

fn load_from_open_file(
    file: File,
    content_path: &str,
    expected_block_size: u64,
    anchor_time: SystemTime,
) -> Result<LoadedPersistedIndex, Error> {
    let current_fingerprints = capture_content_fingerprints(content_path).map_err(|e| {
        Error::from(e).append("Failed reading current content directory fingerprints")
    })?;
    let file_len = file.metadata().map_or(0, |meta| meta.len());

    let mut reader = HashingReader {
        inner: BufReader::with_capacity(IO_BUFFER_BYTES, file),
        hasher: blake3::Hasher::new(),
        bytes_read: 0,
    };

    let mut magic = [0_u8; 8];
    reader
        .read_exact(&mut magic)
        .map_err(|e| Error::from(e).append("Truncated persisted index magic"))?;
    if magic != MAGIC {
        return Err(make_err!(
            Code::InvalidArgument,
            "Persisted index magic mismatch"
        ));
    }

    let mut u64_buf = [0_u8; 8];
    reader.read_exact(&mut u64_buf)?;
    let stored_block_size = u64::from_le_bytes(u64_buf);
    if stored_block_size != expected_block_size {
        return Err(make_err!(
            Code::InvalidArgument,
            "Persisted index block_size {stored_block_size} != expected {expected_block_size}"
        ));
    }

    reader.read_exact(&mut u64_buf)?;
    let next_generation = u64::from_le_bytes(u64_buf);
    if next_generation == 0 {
        return Err(make_err!(
            Code::InvalidArgument,
            "Persisted index has invalid zero next_generation"
        ));
    }

    let mut saved_fingerprints = [DirFingerprint::default(); 5];
    for slot in &mut saved_fingerprints {
        let mut fp_buf = [0_u8; 64];
        reader.read_exact(&mut fp_buf)?;
        *slot = DirFingerprint::from_bytes(&fp_buf);
    }
    if saved_fingerprints != current_fingerprints {
        return Err(make_err!(
            Code::FailedPrecondition,
            "Content directory fingerprints changed since persisted index was written"
        ));
    }

    reader.read_exact(&mut u64_buf)?;
    let digest_count = usize::try_from(u64::from_le_bytes(u64_buf))
        .map_err(|_| make_err!(Code::InvalidArgument, "Digest count overflow"))?;
    reader.read_exact(&mut u64_buf)?;
    let string_count = usize::try_from(u64::from_le_bytes(u64_buf))
        .map_err(|_| make_err!(Code::InvalidArgument, "String count overflow"))?;

    let remaining = file_len.saturating_sub(reader.bytes_read);
    let digest_bytes =
        (digest_count as u64).saturating_mul(PersistedDigestRecord::SERIALIZED_LEN as u64);
    let min_string_bytes = (string_count as u64).saturating_mul(STRING_RECORD_OVERHEAD);
    let min_needed = digest_bytes
        .saturating_add(min_string_bytes)
        .saturating_add(INDEX_CHECKSUM_LEN);
    if min_needed > remaining {
        return Err(make_err!(
            Code::InvalidArgument,
            "Persisted index counts exceed remaining file length"
        ));
    }

    let mut digest_records = Vec::with_capacity(digest_count);
    let mut rec_buf = [0_u8; PersistedDigestRecord::SERIALIZED_LEN];
    for _ in 0..digest_count {
        reader.read_exact(&mut rec_buf)?;
        digest_records.push(PersistedDigestRecord::from_bytes(&rec_buf)?);
    }

    let mut string_records = Vec::with_capacity(string_count);
    for _ in 0..string_count {
        let mut len_buf = [0_u8; 4];
        reader.read_exact(&mut len_buf)?;
        let key_len = u32::from_le_bytes(len_buf) as usize;
        let remaining_for_key = file_len.saturating_sub(reader.bytes_read);
        if key_len > MAX_STRING_KEY_LEN
            || (key_len as u64).saturating_add(STRING_RECORD_OVERHEAD - 4 + INDEX_CHECKSUM_LEN)
                > remaining_for_key
        {
            return Err(make_err!(
                Code::InvalidArgument,
                "Persisted index string key length {key_len} exceeds remaining file length"
            ));
        }
        let mut key_bytes = vec![0_u8; key_len];
        reader.read_exact(&mut key_bytes)?;
        let key = String::from_utf8(key_bytes).map_err(|_| {
            make_err!(
                Code::InvalidArgument,
                "Non-UTF8 string key in persisted index"
            )
        })?;
        let mut tail = [0_u8; 37];
        reader.read_exact(&mut tail)?;
        let version = tail[36];
        if version_from_u8(version).is_none() {
            return Err(make_err!(
                Code::InvalidArgument,
                "Invalid string record version {version}"
            ));
        }
        string_records.push(PersistedStringRecord {
            key,
            data_size: u64::from_le_bytes(tail[0..8].try_into().unwrap()),
            generation: u64::from_le_bytes(tail[8..16].try_into().unwrap()),
            last_access_unix_s: i64::from_le_bytes(tail[16..24].try_into().unwrap()),
            inserted_at_unix_s: i64::from_le_bytes(tail[24..32].try_into().unwrap()),
            lru_order: u32::from_le_bytes(tail[32..36].try_into().unwrap()),
            version,
        });
    }

    let expected_checksum = *reader.hasher.finalize().as_bytes();
    let mut inner_reader = reader.inner;
    let mut actual_checksum = [0_u8; 32];
    inner_reader
        .read_exact(&mut actual_checksum)
        .map_err(|e| Error::from(e).append("Missing persisted index checksum footer"))?;
    if expected_checksum != actual_checksum {
        return Err(make_err!(
            Code::DataLoss,
            "Persisted index checksum mismatch"
        ));
    }
    let mut extra = [0_u8; 1];
    if inner_reader.read(&mut extra)? != 0 {
        return Err(make_err!(
            Code::InvalidArgument,
            "Unexpected trailing bytes after persisted index footer"
        ));
    }

    Ok(LoadedPersistedIndex {
        next_generation: Generation::new(next_generation),
        anchor_unix_s: system_time_to_unix_secs(anchor_time),
        digest_records,
        string_records,
    })
}

pub(crate) fn read_generation_watermark_sync(temp_path: &str) -> u64 {
    let path = format!("{temp_path}/{GENERATION_WATERMARK_FILE}");
    fs::read_to_string(&path)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

pub(crate) fn write_generation_watermark_sync(temp_path: &str, value: u64) -> Result<(), Error> {
    let tmp = format!("{temp_path}/{GENERATION_WATERMARK_TMP_FILE}");
    let dst = format!("{temp_path}/{GENERATION_WATERMARK_FILE}");
    let mut f =
        File::create(&tmp).map_err(|e| Error::from(e).append(format!("Failed creating {tmp}")))?;
    f.write_all(format!("{value}\n").as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|e| Error::from(e).append(format!("Failed writing {tmp}")))?;
    drop(f);
    fs::rename(&tmp, &dst)
        .map_err(|e| Error::from(e).append(format!("Failed renaming {tmp} to {dst}")))?;
    Ok(())
}

pub(crate) fn compute_background_generation_floor(
    temp_path: &str,
    max_seen: u64,
    writable: bool,
) -> Result<(u64, u64), Error> {
    let persisted = read_generation_watermark_sync(temp_path);
    let clock_nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_nanos()
        .saturating_sub(u128::from(EPOCH_2020_UNIX_SECS) * 1_000_000_000);
    let clock_floor = u64::try_from(clock_nanos)
        .unwrap_or(u64::MAX / 2)
        .max(MIN_BACKGROUND_GENERATION_FLOOR);
    let seen_next = max_seen.checked_add(1).ok_or_else(|| {
        make_err!(
            Code::ResourceExhausted,
            "Filesystem generation counter exhausted"
        )
    })?;
    let next_gen = cmp::max(seen_next, cmp::max(persisted, clock_floor));
    let ceiling = next_gen.saturating_add(GENERATION_WATERMARK_STEP);
    if writable && let Err(err) = write_generation_watermark_sync(temp_path, ceiling) {
        warn!(%temp_path, ?err, "Failed persisting generation watermark; continuing with in-memory floor");
    }
    Ok((next_gen, ceiling))
}

pub(crate) const fn digest_key_from_record(rec: &PersistedDigestRecord) -> StoreKey<'static> {
    StoreKey::Digest(DigestInfo::new(rec.packed_hash, rec.digest_size))
}
