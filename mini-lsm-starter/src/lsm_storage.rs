// Copyright (c) 2022-2026 Alex Chi Z
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![allow(unused_variables)] // TODO(you): remove this lint after implementing this mod
#![allow(dead_code)] // TODO(you): remove this lint after implementing this mod

use crate::manifest::ManifestRecord;
use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use anyhow::Result;
use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard, RwLock};

use crate::block::Block;
use crate::compact::{
    CompactionController, CompactionOptions, LeveledCompactionController, LeveledCompactionOptions,
    SimpleLeveledCompactionController, SimpleLeveledCompactionOptions, TieredCompactionController,
};
use crate::iterators::StorageIterator;
use crate::iterators::concat_iterator::SstConcatIterator;
use crate::iterators::merge_iterator::MergeIterator;
use crate::iterators::two_merge_iterator::TwoMergeIterator;
use crate::key::{KeySlice, TS_RANGE_BEGIN, TS_RANGE_END};
use crate::lsm_iterator::{FusedIterator, LsmIterator};
use crate::manifest::Manifest;
use crate::mem_table::{MemTable, MemTableIterator};
use crate::mvcc::LsmMvccInner;
use crate::table::{FileObject, SsTable, SsTableBuilder, SsTableIterator};
use std::ops::Bound::{self, Excluded, Included, Unbounded};

pub type BlockCache = moka::sync::Cache<(usize, usize), Arc<Block>>;

/// Represents the state of the storage engine.
#[derive(Clone)]
pub struct LsmStorageState {
    /// The current memtable.
    pub memtable: Arc<MemTable>,
    /// Immutable memtables, from latest to earliest.
    pub imm_memtables: Vec<Arc<MemTable>>,
    /// L0 SSTs, from latest to earliest.
    pub l0_sstables: Vec<usize>,
    /// SsTables sorted by key range; L1 - L_max for leveled compaction, or tiers for tiered
    /// compaction.
    pub levels: Vec<(usize, Vec<usize>)>,
    /// SST objects.
    pub sstables: HashMap<usize, Arc<SsTable>>,
}

pub enum WriteBatchRecord<T: AsRef<[u8]>> {
    Put(T, T),
    Del(T),
}

impl LsmStorageState {
    /// The smallest ID greater than every ID the manifest mentions.
    fn recover_next_id(records: &[ManifestRecord]) -> usize {
        records
            .iter()
            .flat_map(|record| match record {
                ManifestRecord::Flush(id, _) | ManifestRecord::NewMemtable(id) => {
                    std::slice::from_ref(id)
                }
                ManifestRecord::Compaction(_, output) => output.as_slice(),
            })
            .max()
            .map_or(1, |max_id| max_id + 1)
    }

    /// The largest commit timestamp of any flushed SST, live or since compacted away. Compaction
    /// only copies versions, so `Flush` records bound every timestamp that reached an SST.
    fn recover_max_ts(records: &[ManifestRecord]) -> u64 {
        records
            .iter()
            .filter_map(|record| match record {
                ManifestRecord::Flush(_, max_ts) => Some(*max_ts),
                _ => None,
            })
            .max()
            .unwrap_or(0)
    }

    /// Replay manifest records in order, recording only IDs: `l0_sstables` and `levels` list live
    /// SSTs without opening them, and `imm_memtables` holds an empty placeholder for each memtable
    /// that was never flushed, newest first. The caller must open the SSTs and replace every
    /// placeholder.
    fn shallow_replay_manifest(
        &mut self,
        records: Vec<ManifestRecord>,
        controller: &CompactionController,
    ) {
        for record in records {
            match record {
                ManifestRecord::Flush(id, _) => {
                    self.imm_memtables.retain(|memtable| memtable.id() != id);
                    self.add_flushed_sst(id, controller.flush_to_l0());
                }
                ManifestRecord::NewMemtable(id) => {
                    self.imm_memtables.insert(0, Arc::new(MemTable::create(id)));
                }
                ManifestRecord::Compaction(task, output) => {
                    let (new_state, _obsolete) =
                        controller.apply_compaction_result(self, &task, &output, true);
                    *self = new_state;
                }
            }
        }
    }

    /// Open every SST still referenced by `l0_sstables` or `levels` and insert it into
    /// `sstables`. A missing live SST is an error: the manifest only references durable files.
    fn open_live_ssts(&mut self, path: &Path, block_cache: &Arc<BlockCache>) -> Result<()> {
        let live_ids: Vec<usize> = self
            .l0_sstables
            .iter()
            .chain(self.levels.iter().flat_map(|(_, ids)| ids.iter()))
            .copied()
            .collect();
        for id in live_ids {
            let file = FileObject::open(&LsmStorageInner::path_of_sst_static(path, id))?;
            let sst = SsTable::open(id, Some(block_cache.clone()), file)?;
            self.sstables.insert(id, Arc::new(sst));
        }
        Ok(())
    }

    /// Build the state of the database at `path` (which must exist) by replaying its manifest, or
    /// start a fresh database if there is no manifest. Returns the state, the next unused ID, the
    /// largest commit timestamp already stored, and the manifest handle for future appends.
    fn open_or_recover(
        path: &Path,
        options: &LsmStorageOptions,
        controller: &CompactionController,
        block_cache: &Arc<BlockCache>,
    ) -> Result<(Self, AtomicUsize, u64, Manifest)> {
        let (manifest, records) = Manifest::create_or_recover(path)?;
        let next_id = Self::recover_next_id(&records);
        let flushed_max_ts = Self::recover_max_ts(&records);
        manifest.add_record_when_init(ManifestRecord::NewMemtable(next_id))?;
        let memtable = Arc::new(match options.enable_wal {
            true => MemTable::create_with_wal(
                next_id,
                LsmStorageInner::path_of_wal_static(path, next_id),
            )?,
            false => MemTable::create(next_id),
        });

        // Replay starts from the empty level layout of a fresh database.
        let levels = match &options.compaction_options {
            CompactionOptions::Leveled(LeveledCompactionOptions { max_levels, .. })
            | CompactionOptions::Simple(SimpleLeveledCompactionOptions { max_levels, .. }) => {
                (1..=*max_levels).map(|level| (level, Vec::new())).collect()
            }
            CompactionOptions::Tiered(_) => Vec::new(),
            CompactionOptions::NoCompaction => vec![(1, Vec::new())],
        };
        let mut state = Self {
            memtable,
            imm_memtables: Vec::new(),
            l0_sstables: Vec::new(),
            levels,
            sstables: HashMap::new(),
        };
        state.shallow_replay_manifest(records, controller);
        state.open_live_ssts(path, block_cache)?;
        if options.enable_wal {
            state.imm_memtables = state
                .imm_memtables
                .iter()
                .map(|placeholder| {
                    let id = placeholder.id();
                    let wal_path = LsmStorageInner::path_of_wal_static(path, id);
                    Ok(Arc::new(MemTable::recover_from_wal(id, wal_path)?))
                })
                .collect::<Result<_>>()?;
        }
        // Empty memtables are dropped
        state.imm_memtables.retain(|memtable| !memtable.is_empty());
        // WAL-recovered memtables were never flushed, so no `Flush` record covers their versions.
        let max_ts = state
            .imm_memtables
            .iter()
            .map(|memtable| memtable.max_ts())
            .fold(flushed_max_ts, u64::max);
        if matches!(controller, CompactionController::Leveled(_)) {
            for (_, ids) in &mut state.levels {
                ids.sort_by(|a, b| {
                    state.sstables[a]
                        .first_key()
                        .cmp(state.sstables[b].first_key())
                });
            }
        }

        Ok((state, AtomicUsize::new(next_id + 1), max_ts, manifest))
    }

    fn add_flushed_sst(&mut self, id: usize, flush_to_l0: bool) {
        if flush_to_l0 {
            self.l0_sstables.insert(0, id);
        } else {
            self.levels.insert(0, (id, vec![id]));
        }
    }

    /// All memtables from newest to oldest: the current one, then the immutable ones.
    fn memtables(&self) -> impl Iterator<Item = &Arc<MemTable>> {
        std::iter::once(&self.memtable).chain(self.imm_memtables.iter())
    }

    /// All L0 SSTs from newest to oldest.
    fn l0_ssts(&self) -> impl Iterator<Item = &Arc<SsTable>> {
        self.l0_sstables.iter().map(|id| &self.sstables[id])
    }

    /// SSTs of the given levels (by level number, e.g. `Some(&[1])` for L1, with `0` meaning L0),
    /// in the order the levels are listed. `None` means every level: L0, then each level in
    /// `levels`, from newest to oldest.
    fn level_ssts<'a>(
        &'a self,
        levels: Option<&[usize]>,
    ) -> impl Iterator<Item = &'a Arc<SsTable>> + 'a {
        let level_numbers: Vec<usize> = match levels {
            Some(levels) => levels.to_vec(),
            None => std::iter::once(0)
                .chain(self.levels.iter().map(|(number, _)| *number))
                .collect(),
        };
        level_numbers.into_iter().flat_map(move |level| {
            let ids = if level == 0 {
                &self.l0_sstables
            } else {
                &self
                    .levels
                    .iter()
                    .find(|(number, _)| *number == level)
                    .unwrap_or_else(|| panic!("level {level} does not exist"))
                    .1
            };
            ids.iter().map(move |id| &self.sstables[id])
        })
    }
}

#[derive(Debug, Clone)]
pub struct LsmStorageOptions {
    // Block size in bytes
    pub block_size: usize,
    // SST size in bytes, also the approximate memtable capacity limit
    pub target_sst_size: usize,
    // Maximum number of memtables in memory, flush to L0 when exceeding this limit
    pub num_memtable_limit: usize,
    pub compaction_options: CompactionOptions,
    pub enable_wal: bool,
    pub serializable: bool,
}

impl LsmStorageOptions {
    pub fn default_for_week1_test() -> Self {
        Self {
            block_size: 4096,
            target_sst_size: 2 << 20,
            compaction_options: CompactionOptions::NoCompaction,
            enable_wal: false,
            num_memtable_limit: 50,
            serializable: false,
        }
    }

    pub fn default_for_week1_day6_test() -> Self {
        Self {
            block_size: 4096,
            target_sst_size: 2 << 20,
            compaction_options: CompactionOptions::NoCompaction,
            enable_wal: false,
            num_memtable_limit: 2,
            serializable: false,
        }
    }

    pub fn default_for_week2_test(compaction_options: CompactionOptions) -> Self {
        Self {
            block_size: 4096,
            target_sst_size: 1 << 20, // 1MB
            compaction_options,
            enable_wal: false,
            num_memtable_limit: 2,
            serializable: false,
        }
    }
}

#[derive(Clone, Debug)]
pub enum CompactionFilter {
    Prefix(Bytes),
}

/// The storage interface of the LSM tree.
pub(crate) struct LsmStorageInner {
    pub(crate) state: Arc<RwLock<Arc<LsmStorageState>>>,
    pub(crate) state_lock: Mutex<()>,
    path: PathBuf,
    pub(crate) block_cache: Arc<BlockCache>,
    next_sst_id: AtomicUsize,
    pub(crate) options: Arc<LsmStorageOptions>,
    pub(crate) compaction_controller: CompactionController,
    pub(crate) manifest: Option<Manifest>,
    pub(crate) mvcc: Option<LsmMvccInner>,
    pub(crate) compaction_filters: Arc<Mutex<Vec<CompactionFilter>>>,
}

/// A thin wrapper for `LsmStorageInner` and the user interface for MiniLSM.
pub struct MiniLsm {
    pub(crate) inner: Arc<LsmStorageInner>,
    /// Notifies the L0 flush thread to stop working. (In week 1 day 6)
    flush_notifier: crossbeam_channel::Sender<()>,
    /// The handle for the flush thread. (In week 1 day 6)
    flush_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Notifies the compaction thread to stop working. (In week 2)
    compaction_notifier: crossbeam_channel::Sender<()>,
    /// The handle for the compaction thread. (In week 2)
    compaction_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for MiniLsm {
    fn drop(&mut self) {
        self.compaction_notifier.send(()).ok();
        self.flush_notifier.send(()).ok();
    }
}

impl MiniLsm {
    pub fn close(&self) -> Result<()> {
        self.compaction_notifier.send(()).ok();
        self.flush_notifier.send(()).ok();

        let flush_handle = self.flush_thread.lock().take();
        if let Some(flush_handle) = flush_handle {
            flush_handle.join().expect("Flush synchronization failure.");
        }

        let compaction_handle = self.compaction_thread.lock().take();
        if let Some(compaction_handle) = compaction_handle {
            compaction_handle
                .join()
                .expect("Compaction synchronization failure.");
        }

        // Without a WAL, memtables need to be flushed to SSTs for future recovery
        if !self.inner.options.enable_wal {
            if !self.inner.state.read().memtable.is_empty() {
                self.inner
                    .force_freeze_memtable(&self.inner.state_lock.lock())?;
            }
            while {
                let snapshot = self.inner.state.read();
                !snapshot.imm_memtables.is_empty()
            } {
                self.inner.force_flush_next_imm_memtable()?;
            }
        }
        self.sync()
    }

    /// Start the storage engine by either loading an existing directory or creating a new one if the directory does
    /// not exist.
    pub fn open(path: impl AsRef<Path>, options: LsmStorageOptions) -> Result<Arc<Self>> {
        let inner = Arc::new(LsmStorageInner::open(path, options)?);
        let (tx1, rx) = crossbeam_channel::unbounded();
        let compaction_thread = inner.spawn_compaction_thread(rx)?;
        let (tx2, rx) = crossbeam_channel::unbounded();
        let flush_thread = inner.spawn_flush_thread(rx)?;
        Ok(Arc::new(Self {
            inner,
            flush_notifier: tx2,
            flush_thread: Mutex::new(flush_thread),
            compaction_notifier: tx1,
            compaction_thread: Mutex::new(compaction_thread),
        }))
    }

    pub fn new_txn(&self) -> Result<()> {
        self.inner.new_txn()
    }

    pub fn write_batch<T: AsRef<[u8]>>(&self, batch: &[WriteBatchRecord<T>]) -> Result<()> {
        self.inner.write_batch(batch)
    }

    pub fn add_compaction_filter(&self, compaction_filter: CompactionFilter) {
        self.inner.add_compaction_filter(compaction_filter)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key)
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.inner.put(key, value)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.inner.delete(key)
    }

    pub fn sync(&self) -> Result<()> {
        self.inner.sync()
    }

    pub fn scan(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> Result<FusedIterator<LsmIterator>> {
        self.inner.scan(lower, upper)
    }

    /// Only call this in test cases due to race conditions
    pub fn force_flush(&self) -> Result<()> {
        if !self.inner.state.read().memtable.is_empty() {
            self.inner
                .force_freeze_memtable(&self.inner.state_lock.lock())?;
        }
        if !self.inner.state.read().imm_memtables.is_empty() {
            self.inner.force_flush_next_imm_memtable()?;
        }
        Ok(())
    }

    pub fn force_full_compaction(&self) -> Result<()> {
        self.inner.force_full_compaction()
    }
}

impl LsmStorageInner {
    pub(crate) fn next_sst_id(&self) -> usize {
        self.next_sst_id
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn mvcc(&self) -> &LsmMvccInner {
        self.mvcc.as_ref().unwrap()
    }

    /// Start the storage engine by either loading an existing directory or creating a new one if the directory does
    /// not exist.
    pub(crate) fn open(path: impl AsRef<Path>, options: LsmStorageOptions) -> Result<Self> {
        let compaction_controller = match &options.compaction_options {
            CompactionOptions::Leveled(options) => {
                CompactionController::Leveled(LeveledCompactionController::new(options.clone()))
            }
            CompactionOptions::Tiered(options) => {
                CompactionController::Tiered(TieredCompactionController::new(options.clone()))
            }
            CompactionOptions::Simple(options) => CompactionController::Simple(
                SimpleLeveledCompactionController::new(options.clone()),
            ),
            CompactionOptions::NoCompaction => CompactionController::NoCompaction,
        };
        let block_cache = Arc::new(BlockCache::new(1024));

        let path = path.as_ref();
        std::fs::create_dir_all(path)?;
        let (state, next_sst_id, max_ts, manifest) =
            LsmStorageState::open_or_recover(path, &options, &compaction_controller, &block_cache)?;
        let storage = Self {
            state: Arc::new(RwLock::new(Arc::new(state))),
            state_lock: Mutex::new(()),
            path: path.to_path_buf(),
            block_cache,
            next_sst_id,
            compaction_controller,
            manifest: Some(manifest),
            options: options.into(),
            mvcc: Some(LsmMvccInner::new(max_ts)),
            compaction_filters: Arc::new(Mutex::new(Vec::new())),
        };

        Ok(storage)
    }

    /// Take a consistent, immutable view of the current state.
    pub fn snapshot(&self) -> Arc<LsmStorageState> {
        Arc::clone(&self.state.read())
    }

    /// Make every completed write durable. Frozen memtables' WALs were synced when they were
    /// frozen, so only the current memtable's WAL needs it, plus the directory so every WAL's
    /// file entry survives.
    pub fn sync(&self) -> Result<()> {
        self.state.read().memtable.sync_wal()?;
        self.sync_dir()
    }

    pub fn add_compaction_filter(&self, compaction_filter: CompactionFilter) {
        let mut compaction_filters = self.compaction_filters.lock();
        compaction_filters.push(compaction_filter);
    }

    /// Get a key from the storage. In day 7, this can be further optimized by using a bloom filter.
    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let snapshot = self.snapshot();

        // Newer memtables hold newer versions, so the first memtable with any version of `key`
        // holds its newest one: the first entry in `[key@MAX, key@0]`.
        for memtable in snapshot.memtables() {
            let iter = memtable.scan(
                Included(KeySlice::from_slice_with_ts(key, TS_RANGE_BEGIN)),
                Included(KeySlice::from_slice_with_ts(key, TS_RANGE_END)),
            );
            if !iter.is_valid() {
                continue;
            }
            return Ok(Some(Bytes::copy_from_slice(iter.value())).filter(|v| !v.is_empty()));
        }

        for table in snapshot.level_ssts(None) {
            let table = Arc::clone(table);
            if key < table.first_key().key_ref() || key > table.last_key().key_ref() {
                continue;
            }
            // Skip when there is a bloom filter that tells us we can skip
            if let Some(bloom) = &table.bloom
                && !bloom.may_contain(farmhash::fingerprint32(key))
            {
                continue;
            }
            let iter = SsTableIterator::create_and_seek_to_key(
                table,
                KeySlice::from_slice_with_ts(key, TS_RANGE_BEGIN),
            )?;
            if iter.is_valid() && iter.key().key_ref() == key {
                return Ok(Some(Bytes::copy_from_slice(iter.value())).filter(|v| !v.is_empty()));
            }
        }
        Ok(None)
    }

    pub fn write_batch<T: AsRef<[u8]>>(&self, batch: &[WriteBatchRecord<T>]) -> Result<()> {
        let _write_guard = self.mvcc().write_lock.lock();
        let ts = self.mvcc().latest_commit_ts() + 1;
        let result = self.write_batch_at_ts(batch, ts);
        // Publish even if the batch failed partway: records already written at `ts` stay, so `ts`
        // must never be handed to a later batch. Day 5 makes batches all-or-nothing.
        self.mvcc().update_commit_ts(ts);
        result
    }

    /// Write every record of `batch` at `ts`. The caller holds the MVCC write lock.
    fn write_batch_at_ts<T: AsRef<[u8]>>(
        &self,
        batch: &[WriteBatchRecord<T>],
        ts: u64,
    ) -> Result<()> {
        for record in batch {
            match record {
                WriteBatchRecord::Put(key, value) => {
                    // memtable.put only requires a shared reference so we only need a read lock
                    self.state.read().memtable.put(
                        KeySlice::from_slice_with_ts(key.as_ref(), ts),
                        value.as_ref(),
                    )?;
                }
                WriteBatchRecord::Del(key) => {
                    self.state
                        .read()
                        .memtable
                        .put(KeySlice::from_slice_with_ts(key.as_ref(), ts), &[])?;
                }
            }

            if self.state.read().memtable.approximate_size() > self.options.target_sst_size {
                let state_lock = self.state_lock.lock();
                if self.state.read().memtable.approximate_size() > self.options.target_sst_size {
                    self.force_freeze_memtable(&state_lock)?
                }
            }
        }
        Ok(())
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.write_batch(&[WriteBatchRecord::Put(key, value)])
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.write_batch(&[WriteBatchRecord::Del(key)])
    }

    pub(crate) fn path_of_sst_static(path: impl AsRef<Path>, id: usize) -> PathBuf {
        path.as_ref().join(format!("{:05}.sst", id))
    }

    pub(crate) fn path_of_sst(&self, id: usize) -> PathBuf {
        Self::path_of_sst_static(&self.path, id)
    }

    pub(crate) fn path_of_wal_static(path: impl AsRef<Path>, id: usize) -> PathBuf {
        path.as_ref().join(format!("{:05}.wal", id))
    }

    pub(crate) fn path_of_wal(&self, id: usize) -> PathBuf {
        Self::path_of_wal_static(&self.path, id)
    }

    pub(super) fn sync_dir(&self) -> Result<()> {
        File::open(&self.path)?.sync_all()?;
        Ok(())
    }

    /// Force freeze the current memtable to an immutable memtable
    pub fn force_freeze_memtable(&self, state_lock_observer: &MutexGuard<'_, ()>) -> Result<()> {
        let mut guard = self.state.write();
        let mut snapshot = guard.as_ref().clone();
        let new_memtable_id = self.next_sst_id();
        if let Some(manifest) = self.manifest.as_ref() {
            manifest.add_record(
                state_lock_observer,
                ManifestRecord::NewMemtable(new_memtable_id),
            )?;
        }
        let new_memtable = Arc::new(match self.options.enable_wal {
            true => MemTable::create_with_wal(new_memtable_id, self.path_of_wal(new_memtable_id))?,
            false => MemTable::create(new_memtable_id),
        });
        let old_memtable = std::mem::replace(&mut snapshot.memtable, new_memtable);
        // The old memtable takes no more writes, and `sync` only reaches the current one.
        old_memtable.sync_wal()?;
        snapshot.imm_memtables.insert(0, old_memtable);
        *guard = Arc::new(snapshot);
        Ok(())
    }

    /// Force flush the earliest-created immutable memtable to disk
    pub fn force_flush_next_imm_memtable(&self) -> Result<()> {
        let state_guard = self.state_lock.lock();

        let Some(oldest_memtable) = self.state.read().imm_memtables.last().cloned() else {
            return Ok(());
        };
        let sst_id = oldest_memtable.id();
        if oldest_memtable.is_empty() {
            // An SST must have a block, so drop the memtable without an SST or a `Flush` record.
            // Recovery drops it again, since its `NewMemtable` stays unretired.
            let mut new_state = self.state.read().as_ref().clone();
            new_state.imm_memtables.pop();
            *self.state.write() = Arc::new(new_state);
            return Ok(());
        }

        let max_ts = oldest_memtable.max_ts();
        let mut sst_builder = SsTableBuilder::new(self.options.block_size);
        oldest_memtable.flush(&mut sst_builder)?;
        let sst = sst_builder.build(
            sst_id,
            Some(self.block_cache.clone()),
            self.path_of_sst(sst_id),
        )?;

        let mut new_state = self.state.read().as_ref().clone();
        let removed = new_state.imm_memtables.pop().unwrap();
        debug_assert_eq!(removed.id(), sst_id);
        new_state.sstables.insert(sst_id, Arc::new(sst));
        new_state.add_flushed_sst(sst_id, self.compaction_controller.flush_to_l0());
        if let Some(manifest) = self.manifest.as_ref() {
            manifest.add_record(&state_guard, ManifestRecord::Flush(sst_id, max_ts))?;
        }
        *self.state.write() = Arc::new(new_state);
        Ok(())
    }

    pub fn new_txn(&self) -> Result<()> {
        // no-op
        Ok(())
    }

    fn scan_memtables(
        snapshot: &LsmStorageState,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> MergeIterator<MemTableIterator> {
        // Each bound keeps its kind; the timestamp sentinel picks which end of the user key's
        // versions it sits on (versions sort newest first, so `@MAX` precedes and `@0` follows them).
        let lower = match lower {
            Included(k) => Included(KeySlice::from_slice_with_ts(k, TS_RANGE_BEGIN)),
            Excluded(k) => Excluded(KeySlice::from_slice_with_ts(k, TS_RANGE_END)),
            Unbounded => Unbounded,
        };
        let upper = match upper {
            Included(k) => Included(KeySlice::from_slice_with_ts(k, TS_RANGE_END)),
            Excluded(k) => Excluded(KeySlice::from_slice_with_ts(k, TS_RANGE_BEGIN)),
            Unbounded => Unbounded,
        };
        let iters = snapshot
            .memtables()
            .map(|memtable| Box::new(memtable.scan(lower, upper)))
            .collect();
        MergeIterator::create(iters)
    }

    /// Create an iterator over a range of keys.
    pub fn scan(
        &self,
        _lower: Bound<&[u8]>,
        _upper: Bound<&[u8]>,
    ) -> Result<FusedIterator<LsmIterator>> {
        let snapshot = self.snapshot();
        let merged_memtable_iter = Self::scan_memtables(&snapshot, _lower, _upper);

        let seek_key = match _lower {
            Included(x) | Excluded(x) => KeySlice::from_slice_with_ts(x, TS_RANGE_BEGIN),
            Unbounded => KeySlice::from_slice(&[]),
        };

        let l0_iters = snapshot
            .l0_ssts()
            .filter(|table| table.range_overlap(_lower, _upper))
            .map(|table| {
                SsTableIterator::create_and_seek_to_key(Arc::clone(table), seek_key).map(Box::new)
            })
            .collect::<Result<Vec<_>>>()?;

        // One concat iterator per level; levels are stored shallowest first, so the newer level
        // has the smaller index and wins on duplicate keys.
        let level_iters = snapshot
            .levels
            .iter()
            .map(|(level, _)| {
                let tables = snapshot.level_ssts(Some(&[*level])).cloned().collect();
                SstConcatIterator::create_and_seek_to_key(tables, seek_key).map(Box::new)
            })
            .collect::<Result<Vec<_>>>()?;

        let mut iter = LsmIterator::new(
            TwoMergeIterator::create(
                TwoMergeIterator::create(merged_memtable_iter, MergeIterator::create(l0_iters))?,
                MergeIterator::create(level_iters),
            )?,
            _upper.map(Bytes::copy_from_slice),
        )?;
        // The merged iterator yields each key at most once, so one `next` skips an excluded bound.
        if let Excluded(x) = _lower
            && iter.is_valid()
            && iter.key() == x
        {
            iter.next()?;
        }
        Ok(FusedIterator::new(iter))
    }
}
