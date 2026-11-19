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
pub struct TieredCompactionTask {
    pub tiers: Vec<(usize, Vec<usize>)>,
    pub bottom_tier_included: bool,
}

#[derive(Debug, Clone)]
pub struct TieredCompactionOptions {
    pub num_tiers: usize,
    pub max_size_amplification_percent: usize,
    pub size_ratio: usize,
    pub min_merge_width: usize,
    pub max_merge_width: Option<usize>,
}

pub struct TieredCompactionController {
    options: TieredCompactionOptions,
}

impl TieredCompactionController {
    pub fn new(options: TieredCompactionOptions) -> Self {
        Self { options }
    }

    pub fn generate_compaction_task(
        &self,
        snapshot: &LsmStorageState,
    ) -> Option<TieredCompactionTask> {
        assert!(
            snapshot.l0_sstables.is_empty(),
            "should not add l0 ssts in tiered compaction"
        );
        let tiers = &snapshot.levels;
        if tiers.len() < self.options.num_tiers {
            return None;
        }
        let sizes: Vec<usize> = tiers.iter().map(|(_, ssts)| ssts.len()).collect();
        let prefix = |width: usize| TieredCompactionTask {
            tiers: tiers[..width].to_vec(),
            bottom_tier_included: width == tiers.len(),
        };

        let bottom = *sizes.last()?;
        let upper: usize = sizes[..sizes.len() - 1].iter().sum();
        if upper * 100 >= self.options.max_size_amplification_percent * bottom {
            return Some(prefix(tiers.len()));
        }

        let mut newer = 0;
        for width in 1..tiers.len() {
            newer += sizes[width - 1];
            if sizes[width] * 100 > (100 + self.options.size_ratio) * newer
                && width >= self.options.min_merge_width
            {
                return Some(prefix(width));
            }
        }

        let width = self
            .options
            .max_merge_width
            .map_or(tiers.len(), |max| max.min(tiers.len()));
        Some(prefix(width))
    }

    pub fn apply_compaction_result(
        &self,
        snapshot: &LsmStorageState,
        task: &TieredCompactionTask,
        output: &[usize],
    ) -> (LsmStorageState, Vec<usize>) {
        let mut state = snapshot.clone();
        let first_tier = task.tiers[0].0;
        let start = state
            .levels
            .iter()
            .position(|(id, _)| *id == first_tier)
            .expect("compacted tier missing from state");
        let end = start + task.tiers.len();
        assert_eq!(
            state.levels.get(start..end),
            Some(task.tiers.as_slice()),
            "compacted tiers changed during compaction"
        );
        let replacement = output.first().map(|&tier_id| (tier_id, output.to_vec()));
        state.levels.splice(start..end, replacement);

        let compacted = task
            .tiers
            .iter()
            .flat_map(|(_, ssts)| ssts.iter().copied())
            .collect();
        (state, compacted)
    }
}
