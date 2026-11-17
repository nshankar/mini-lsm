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

#[derive(Debug, Clone)]
pub struct SimpleLeveledCompactionOptions {
    pub size_ratio_percent: usize,
    pub level0_file_num_compaction_trigger: usize,
    pub max_levels: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SimpleLeveledCompactionTask {
    // if upper_level is `None`, then it is L0 compaction
    pub upper_level: Option<usize>,
    pub upper_level_sst_ids: Vec<usize>,
    pub lower_level: usize,
    pub lower_level_sst_ids: Vec<usize>,
    pub is_lower_level_bottom_level: bool,
}

pub struct SimpleLeveledCompactionController {
    options: SimpleLeveledCompactionOptions,
}

impl SimpleLeveledCompactionController {
    pub fn new(options: SimpleLeveledCompactionOptions) -> Self {
        Self { options }
    }

    /// Generates a compaction task.
    ///
    /// Returns `None` if no compaction needs to be scheduled. The order of SSTs in the compaction task id vector matters.
    pub fn generate_compaction_task(
        &self,
        snapshot: &LsmStorageState,
    ) -> Option<SimpleLeveledCompactionTask> {
        let max_levels = self.options.max_levels;

        // Drain L0 first. An empty L0 never triggers, so this cannot loop forever.
        if !snapshot.l0_sstables.is_empty()
            && snapshot.l0_sstables.len() >= self.options.level0_file_num_compaction_trigger
        {
            return Some(SimpleLeveledCompactionTask {
                upper_level: None,
                upper_level_sst_ids: snapshot.l0_sstables.clone(),
                lower_level: 1,
                lower_level_sst_ids: snapshot.levels[0].1.clone(),
                is_lower_level_bottom_level: max_levels == 1,
            });
        }

        // Levels are numbered from 1, so level `n` is `levels[n - 1]`.
        for upper in 1..max_levels {
            let upper_ids = &snapshot.levels[upper - 1].1;
            let lower_ids = &snapshot.levels[upper].1;
            // An empty upper level has nothing to merge down.
            if upper_ids.is_empty() {
                continue;
            }
            if lower_ids.len() * 100 / upper_ids.len() < self.options.size_ratio_percent {
                return Some(SimpleLeveledCompactionTask {
                    upper_level: Some(upper),
                    upper_level_sst_ids: upper_ids.clone(),
                    lower_level: upper + 1,
                    lower_level_sst_ids: lower_ids.clone(),
                    is_lower_level_bottom_level: upper + 1 == max_levels,
                });
            }
        }
        None
    }

    /// Apply the compaction result.
    ///
    /// The compactor will call this function with the compaction task and the list of SST ids generated. This function applies the
    /// result and generates a new LSM state. The functions should only change `l0_sstables` and `levels` without changing memtables
    /// and `sstables` hash map. Though there should only be one thread running compaction jobs, you should think about the case
    /// where an L0 SST gets flushed while the compactor generates new SSTs, and with that in mind, you should do some sanity checks
    /// in your implementation.
    pub fn apply_compaction_result(
        &self,
        snapshot: &LsmStorageState,
        task: &SimpleLeveledCompactionTask,
        output: &[usize],
    ) -> (LsmStorageState, Vec<usize>) {
        let mut state = snapshot.clone();
        let captured = &task.upper_level_sst_ids;

        match task.upper_level {
            None => {
                // Flushes prepend to L0, so the captured files are the oldest suffix; files
                // flushed while the compaction ran stay at the front.
                assert!(
                    state.l0_sstables.ends_with(captured),
                    "L0 no longer ends with the compacted ssts"
                );
                state
                    .l0_sstables
                    .truncate(state.l0_sstables.len() - captured.len());
            }
            Some(upper) => {
                assert_eq!(
                    &state.levels[upper - 1].1,
                    captured,
                    "L{upper} changed during compaction"
                );
                state.levels[upper - 1].1.clear();
            }
        }

        let lower = &mut state.levels[task.lower_level - 1].1;
        assert_eq!(
            lower, &task.lower_level_sst_ids,
            "L{} changed during compaction",
            task.lower_level
        );
        *lower = output.to_vec();

        let compacted = captured
            .iter()
            .chain(&task.lower_level_sst_ids)
            .copied()
            .collect();
        (state, compacted)
    }
}
