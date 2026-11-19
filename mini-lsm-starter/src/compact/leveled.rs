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

use serde::{Deserialize, Serialize};

use crate::lsm_storage::LsmStorageState;

#[derive(Debug, Serialize, Deserialize)]
pub struct LeveledCompactionTask {
    // if upper_level is `None`, then it is L0 compaction
    pub upper_level: Option<usize>,
    pub upper_level_sst_ids: Vec<usize>,
    pub lower_level: usize,
    pub lower_level_sst_ids: Vec<usize>,
    pub is_lower_level_bottom_level: bool,
}

#[derive(Debug, Clone)]
pub struct LeveledCompactionOptions {
    pub level_size_multiplier: usize,
    pub level0_file_num_compaction_trigger: usize,
    pub max_levels: usize,
    pub base_level_size_mb: usize,
}

pub struct LeveledCompactionController {
    options: LeveledCompactionOptions,
}

impl LeveledCompactionController {
    pub fn new(options: LeveledCompactionOptions) -> Self {
        Self { options }
    }

    fn find_overlapping_ssts(
        &self,
        snapshot: &LsmStorageState,
        sst_ids: &[usize],
        in_level: usize,
    ) -> Vec<usize> {
        let first = sst_ids
            .iter()
            .map(|id| snapshot.sstables[id].first_key())
            .min()
            .expect("overlap query needs at least one sst");
        let last = sst_ids
            .iter()
            .map(|id| snapshot.sstables[id].last_key())
            .max()
            .expect("overlap query needs at least one sst");
        snapshot.levels[in_level - 1]
            .1
            .iter()
            .filter(|id| {
                let sst = &snapshot.sstables[*id];
                sst.first_key() <= last && first <= sst.last_key()
            })
            .copied()
            .collect()
    }

    fn level_size(snapshot: &LsmStorageState, level: usize) -> u64 {
        snapshot.levels[level - 1]
            .1
            .iter()
            .map(|id| snapshot.sstables[id].table_size())
            .sum()
    }

    fn target_sizes(&self, snapshot: &LsmStorageState) -> Vec<u64> {
        let max_levels = self.options.max_levels;
        let base_size = self.options.base_level_size_mb as u64 * 1024 * 1024;
        let mut targets = vec![0; max_levels];
        targets[max_levels - 1] = Self::level_size(snapshot, max_levels).max(base_size);
        for i in (0..max_levels - 1).rev() {
            if targets[i + 1] > base_size {
                targets[i] = targets[i + 1] / self.options.level_size_multiplier as u64;
            }
        }
        targets
    }

    pub fn generate_compaction_task(
        &self,
        snapshot: &LsmStorageState,
    ) -> Option<LeveledCompactionTask> {
        let max_levels = self.options.max_levels;
        let targets = self.target_sizes(snapshot);

        if !snapshot.l0_sstables.is_empty()
            && snapshot.l0_sstables.len() >= self.options.level0_file_num_compaction_trigger
        {
            let base_level = targets
                .iter()
                .position(|&target| target > 0)
                .expect("bottom level always has a positive target")
                + 1;
            return Some(LeveledCompactionTask {
                upper_level: None,
                upper_level_sst_ids: snapshot.l0_sstables.clone(),
                lower_level: base_level,
                lower_level_sst_ids: self.find_overlapping_ssts(
                    snapshot,
                    &snapshot.l0_sstables,
                    base_level,
                ),
                is_lower_level_bottom_level: base_level == max_levels,
            });
        }

        let mut best: Option<(usize, f64)> = None;
        for level in 1..max_levels {
            let target = targets[level - 1];
            if target == 0 {
                continue;
            }
            let ratio = Self::level_size(snapshot, level) as f64 / target as f64;
            if ratio > 1.0 && best.is_none_or(|(_, best_ratio)| ratio > best_ratio) {
                best = Some((level, ratio));
            }
        }
        let (upper, _) = best?;

        let oldest = *snapshot.levels[upper - 1]
            .1
            .iter()
            .min()
            .expect("an overfull level has at least one sst");
        Some(LeveledCompactionTask {
            upper_level: Some(upper),
            upper_level_sst_ids: vec![oldest],
            lower_level: upper + 1,
            lower_level_sst_ids: self.find_overlapping_ssts(snapshot, &[oldest], upper + 1),
            is_lower_level_bottom_level: upper + 1 == max_levels,
        })
    }

    /// Removes exactly the task's input SSTs and adds `output` to the lower level. Outside of
    /// recovery the lower level is re-sorted by first key, which requires every SST in it,
    /// including `output`, to be present in `snapshot.sstables`. During manifest replay no SST is
    /// loaded yet, so sorting is left to the caller once recovery has opened the files.
    pub fn apply_compaction_result(
        &self,
        snapshot: &LsmStorageState,
        task: &LeveledCompactionTask,
        output: &[usize],
        in_recovery: bool,
    ) -> (LsmStorageState, Vec<usize>) {
        let mut state = snapshot.clone();

        let upper_ids = match task.upper_level {
            None => &mut state.l0_sstables,
            Some(upper) => &mut state.levels[upper - 1].1,
        };
        Self::remove_exactly(upper_ids, &task.upper_level_sst_ids);

        let lower_ids = &mut state.levels[task.lower_level - 1].1;
        Self::remove_exactly(lower_ids, &task.lower_level_sst_ids);
        lower_ids.extend_from_slice(output);
        if !in_recovery {
            let sstables = &snapshot.sstables;
            let lower_ids = &mut state.levels[task.lower_level - 1].1;
            lower_ids.sort_by(|a, b| sstables[a].first_key().cmp(sstables[b].first_key()));
        }

        let compacted = task
            .upper_level_sst_ids
            .iter()
            .chain(&task.lower_level_sst_ids)
            .copied()
            .collect();
        (state, compacted)
    }

    fn remove_exactly(ids: &mut Vec<usize>, to_remove: &[usize]) {
        let before = ids.len();
        ids.retain(|id| !to_remove.contains(id));
        assert_eq!(
            before - ids.len(),
            to_remove.len(),
            "compaction inputs missing from level"
        );
    }
}
