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

mod leveled;
mod simple_leveled;
mod tiered;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
pub use leveled::{LeveledCompactionController, LeveledCompactionOptions, LeveledCompactionTask};
use serde::{Deserialize, Serialize};
pub use simple_leveled::{
    SimpleLeveledCompactionController, SimpleLeveledCompactionOptions, SimpleLeveledCompactionTask,
};
pub use tiered::{TieredCompactionController, TieredCompactionOptions, TieredCompactionTask};

use crate::iterators::StorageIterator;
use crate::iterators::concat_iterator::SstConcatIterator;
use crate::iterators::merge_iterator::MergeIterator;
use crate::iterators::two_merge_iterator::TwoMergeIterator;
use crate::key::KeySlice;
use crate::lsm_storage::{LsmStorageInner, LsmStorageState};
use crate::manifest::ManifestRecord;
use crate::table::{SsTable, SsTableBuilder, SsTableIterator};

#[derive(Debug, Serialize, Deserialize)]
pub enum CompactionTask {
    Leveled(LeveledCompactionTask),
    Tiered(TieredCompactionTask),
    Simple(SimpleLeveledCompactionTask),
    ForceFullCompaction {
        l0_sstables: Vec<usize>,
        l1_sstables: Vec<usize>,
    },
}

impl CompactionTask {
    fn compact_to_bottom_level(&self) -> bool {
        match self {
            CompactionTask::ForceFullCompaction { .. } => true,
            CompactionTask::Leveled(task) => task.is_lower_level_bottom_level,
            CompactionTask::Simple(task) => task.is_lower_level_bottom_level,
            CompactionTask::Tiered(task) => task.bottom_tier_included,
        }
    }
}

pub(crate) enum CompactionController {
    Leveled(LeveledCompactionController),
    Tiered(TieredCompactionController),
    Simple(SimpleLeveledCompactionController),
    NoCompaction,
}

impl CompactionController {
    pub fn generate_compaction_task(&self, snapshot: &LsmStorageState) -> Option<CompactionTask> {
        match self {
            CompactionController::Leveled(ctrl) => ctrl
                .generate_compaction_task(snapshot)
                .map(CompactionTask::Leveled),
            CompactionController::Simple(ctrl) => ctrl
                .generate_compaction_task(snapshot)
                .map(CompactionTask::Simple),
            CompactionController::Tiered(ctrl) => ctrl
                .generate_compaction_task(snapshot)
                .map(CompactionTask::Tiered),
            CompactionController::NoCompaction => unreachable!(),
        }
    }

    pub fn apply_compaction_result(
        &self,
        snapshot: &LsmStorageState,
        task: &CompactionTask,
        output: &[usize],
        in_recovery: bool,
    ) -> (LsmStorageState, Vec<usize>) {
        match (self, task) {
            (CompactionController::Leveled(ctrl), CompactionTask::Leveled(task)) => {
                ctrl.apply_compaction_result(snapshot, task, output, in_recovery)
            }
            (CompactionController::Simple(ctrl), CompactionTask::Simple(task)) => {
                ctrl.apply_compaction_result(snapshot, task, output)
            }
            (CompactionController::Tiered(ctrl), CompactionTask::Tiered(task)) => {
                ctrl.apply_compaction_result(snapshot, task, output)
            }
            (
                _,
                CompactionTask::ForceFullCompaction {
                    l0_sstables,
                    l1_sstables,
                },
            ) => {
                let mut state = snapshot.clone();
                state.l0_sstables.retain(|id| !l0_sstables.contains(id));
                state.levels[0].1 = output.to_vec();
                (
                    state,
                    [l0_sstables.as_slice(), l1_sstables.as_slice()].concat(),
                )
            }
            _ => unreachable!(),
        }
    }
}

impl CompactionController {
    pub fn flush_to_l0(&self) -> bool {
        matches!(
            self,
            Self::Leveled(_) | Self::Simple(_) | Self::NoCompaction
        )
    }
}

#[derive(Debug, Clone)]
pub enum CompactionOptions {
    /// Leveled compaction with partial compaction + dynamic level support (= RocksDB's Leveled
    /// Compaction)
    Leveled(LeveledCompactionOptions),
    /// Tiered compaction (= RocksDB's universal compaction)
    Tiered(TieredCompactionOptions),
    /// Simple leveled compaction
    Simple(SimpleLeveledCompactionOptions),
    /// In no compaction mode (week 1), always flush to L0
    NoCompaction,
}

fn ssts_by_id(snapshot: &LsmStorageState, ids: &[usize]) -> Result<Vec<Arc<SsTable>>> {
    ids.iter()
        .map(|id| {
            snapshot
                .sstables
                .get(id)
                .cloned()
                .ok_or_else(|| anyhow!("compaction input sst {id} not found"))
        })
        .collect()
}

impl LsmStorageInner {
    fn compact(&self, task: &CompactionTask) -> Result<Vec<Arc<SsTable>>> {
        let bottom_level = task.compact_to_bottom_level();
        match task {
            CompactionTask::Leveled(task) => self.compact_upper_into_lower(
                task.upper_level,
                &task.upper_level_sst_ids,
                &task.lower_level_sst_ids,
                bottom_level,
            ),
            CompactionTask::Tiered(task) => {
                let snapshot = self.snapshot();
                let iters = task
                    .tiers
                    .iter()
                    .map(|(_, ssts)| {
                        Ok(Box::new(SstConcatIterator::create_and_seek_to_first(
                            ssts_by_id(&snapshot, ssts)?,
                        )?))
                    })
                    .collect::<Result<Vec<_>>>()?;
                self.compact_from_iter(MergeIterator::create(iters), bottom_level)
            }
            CompactionTask::Simple(task) => self.compact_upper_into_lower(
                task.upper_level,
                &task.upper_level_sst_ids,
                &task.lower_level_sst_ids,
                bottom_level,
            ),
            CompactionTask::ForceFullCompaction {
                l0_sstables,
                l1_sstables,
            } => {
                let snapshot = self.snapshot();
                let iters = ssts_by_id(&snapshot, &[l0_sstables.as_slice(), l1_sstables].concat())?
                    .into_iter()
                    .map(|table| Ok(Box::new(SsTableIterator::create_and_seek_to_first(table)?)))
                    .collect::<Result<Vec<_>>>()?;
                self.compact_from_iter(MergeIterator::create(iters), bottom_level)
            }
        }
    }

    fn compact_upper_into_lower(
        &self,
        upper_level: Option<usize>,
        upper_level_sst_ids: &[usize],
        lower_level_sst_ids: &[usize],
        bottom_level: bool,
    ) -> Result<Vec<Arc<SsTable>>> {
        let snapshot = self.snapshot();
        let lower = SstConcatIterator::create_and_seek_to_first(ssts_by_id(
            &snapshot,
            lower_level_sst_ids,
        )?)?;
        let upper_tables = ssts_by_id(&snapshot, upper_level_sst_ids)?;
        match upper_level {
            // L0 files can overlap, so merge them; earlier ids are newer and win.
            None => {
                let iters = upper_tables
                    .into_iter()
                    .map(|table| Ok(Box::new(SsTableIterator::create_and_seek_to_first(table)?)))
                    .collect::<Result<Vec<_>>>()?;
                let upper = MergeIterator::create(iters);
                self.compact_from_iter(TwoMergeIterator::create(upper, lower)?, bottom_level)
            }
            Some(_) => {
                let upper = SstConcatIterator::create_and_seek_to_first(upper_tables)?;
                self.compact_from_iter(TwoMergeIterator::create(upper, lower)?, bottom_level)
            }
        }
    }

    fn compact_from_iter(
        &self,
        mut iter: impl 'static + for<'a> StorageIterator<KeyType<'a> = KeySlice<'a>>,
        bottom_level: bool,
    ) -> Result<Vec<Arc<SsTable>>> {
        let new_builder = || SsTableBuilder::new(self.options.block_size);
        let finish = |builder: SsTableBuilder| -> Result<Arc<SsTable>> {
            let id = self.next_sst_id();
            Ok(Arc::new(builder.build(
                id,
                Some(self.block_cache.clone()),
                self.path_of_sst(id),
            )?))
        };

        let mut output = Vec::new();
        let mut builder = new_builder();
        // User key of the last entry examined; every version of one user key goes into one SST.
        let mut last_user_key = Vec::new();
        let watermark = self.mvcc().watermark();
        while iter.is_valid() {
            let key = iter.key();
            // A tombstone at or below the watermark can be safetly dropped
            let drop_tombstone = bottom_level && key.ts() <= watermark && iter.value().is_empty();
            if !drop_tombstone {
                if !builder.is_empty()
                    && builder.estimated_size() >= self.options.target_sst_size
                    && key.key_ref() != last_user_key.as_slice()
                {
                    output.push(finish(std::mem::replace(&mut builder, new_builder()))?);
                }
                builder.add(key, iter.value());
            }
            last_user_key = key.key_ref().to_vec();
            // For each key, keep all versions > watermark and 1 version <= watermark. Skip the rest.
            if key.ts() <= watermark {
                while iter.is_valid() && iter.key().key_ref() == last_user_key.as_slice() {
                    iter.next()?;
                }
            } else {
                iter.next()?;
            }
        }
        if !builder.is_empty() {
            output.push(finish(builder)?);
        }
        Ok(output)
    }

    pub fn force_full_compaction(&self) -> Result<()> {
        let snapshot = self.state.read().as_ref().clone();
        let l0_sstables = snapshot.l0_sstables.clone();
        // levels[0] expected to exist
        let l1_sstables = snapshot.levels[0].1.clone();
        if snapshot.levels[1..]
            .iter()
            .any(|(_, ssts)| !ssts.is_empty())
        {
            bail!("force full compaction only supports L0 and L1, but lower levels are non-empty");
        }
        let task = CompactionTask::ForceFullCompaction {
            l0_sstables,
            l1_sstables,
        };
        let ssts = self.compact(&task)?;
        self.commit_compaction(task, ssts)
    }

    /// Swaps a finished compaction into the live state.
    ///
    /// The task is applied to the live state (not the snapshot the task was generated from, which
    /// may have missed flushes) while holding `state_lock`. The `sstables` map and the files on
    /// disk are updated here.
    fn commit_compaction(&self, task: CompactionTask, ssts: Vec<Arc<SsTable>>) -> Result<()> {
        let output_ids: Vec<usize> = ssts.iter().map(|sst| sst.sst_id()).collect();
        let compacted =
            {
                let state_guard = self.state_lock.lock();
                // Outputs are visible to `apply_compaction_result` so it can order them by key.
                let mut live = self.snapshot().as_ref().clone();
                for sst in &ssts {
                    live.sstables.insert(sst.sst_id(), sst.clone());
                }
                let (mut new_state, compacted) = self
                    .compaction_controller
                    .apply_compaction_result(&live, &task, &output_ids, false);
                for id in &compacted {
                    new_state.sstables.remove(id);
                }
                for sst in ssts {
                    new_state.sstables.insert(sst.sst_id(), sst);
                }
                if let Some(manifest) = self.manifest.as_ref() {
                    manifest
                        .add_record(&state_guard, ManifestRecord::Compaction(task, output_ids))?;
                }
                *self.state.write() = Arc::new(new_state);
                compacted
            };

        // A crash before this leaves orphan files
        // Readers still holding an old snapshot keep their open file handles on unix.
        for id in &compacted {
            std::fs::remove_file(self.path_of_sst(*id))?;
        }
        Ok(())
    }

    fn trigger_compaction(&self) -> Result<()> {
        let snapshot = self.snapshot();
        let Some(task) = self
            .compaction_controller
            .generate_compaction_task(&snapshot)
        else {
            return Ok(());
        };
        let ssts = self.compact(&task)?;
        self.commit_compaction(task, ssts)
    }

    pub(crate) fn spawn_compaction_thread(
        self: &Arc<Self>,
        rx: crossbeam_channel::Receiver<()>,
    ) -> Result<Option<std::thread::JoinHandle<()>>> {
        if let CompactionOptions::Leveled(_)
        | CompactionOptions::Simple(_)
        | CompactionOptions::Tiered(_) = self.options.compaction_options
        {
            let this = self.clone();
            let handle = std::thread::spawn(move || {
                let ticker = crossbeam_channel::tick(Duration::from_millis(50));
                loop {
                    crossbeam_channel::select! {
                        recv(ticker) -> _ => {
                            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                                || this.trigger_compaction(),
                            ));
                            match result {
                                Ok(Ok(())) => {}
                                Ok(Err(e)) => eprintln!("compaction failed: {}", e),
                                // A panic means a compaction invariant broke, so fail loudly.
                                Err(_) => {
                                    eprintln!("compaction thread panicked, aborting");
                                    std::process::abort();
                                }
                            }
                        },
                        recv(rx) -> _ => return
                    }
                }
            });
            return Ok(Some(handle));
        }
        Ok(None)
    }

    fn trigger_flush(&self) -> Result<()> {
        if self.state.read().imm_memtables.len() >= self.options.num_memtable_limit {
            self.force_flush_next_imm_memtable()?;
        }
        Ok(())
    }

    pub(crate) fn spawn_flush_thread(
        self: &Arc<Self>,
        rx: crossbeam_channel::Receiver<()>,
    ) -> Result<Option<std::thread::JoinHandle<()>>> {
        let this = self.clone();
        let handle = std::thread::spawn(move || {
            let ticker = crossbeam_channel::tick(Duration::from_millis(50));
            loop {
                crossbeam_channel::select! {
                    recv(ticker) -> _ => if let Err(e) = this.trigger_flush() {
                        eprintln!("flush failed: {}", e);
                    },
                    recv(rx) -> _ => return
                }
            }
        });
        Ok(Some(handle))
    }
}
