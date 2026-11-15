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

use std::sync::Arc;

use anyhow::Result;

use super::StorageIterator;
use crate::{
    key::KeySlice,
    table::{SsTable, SsTableIterator},
};

/// Concat multiple iterators ordered in key order and their key ranges do not overlap. We do not want to create the
/// iterators when initializing this iterator to reduce the overhead of seeking.
pub struct SstConcatIterator {
    current: Option<SsTableIterator>,
    next_sst_idx: usize,
    sstables: Vec<Arc<SsTable>>,
}

impl SstConcatIterator {
    pub fn create_and_seek_to_first(sstables: Vec<Arc<SsTable>>) -> Result<Self> {
        let current = sstables
            .first()
            .cloned()
            .map(SsTableIterator::create_and_seek_to_first)
            .transpose()?;
        let next_sst_idx = match sstables.get(1) {
            Some(sst) => sst.sst_id(),
            None => sstables.len(),
        };
        Ok(SstConcatIterator {
            current,
            next_sst_idx,
            sstables,
        })
    }

    pub fn create_and_seek_to_key(sstables: Vec<Arc<SsTable>>, key: KeySlice) -> Result<Self> {
        let current_idx = sstables
            .partition_point(|sst| sst.first_key().as_key_slice() <= key)
            .saturating_sub(1);
        let current = sstables
            .get(current_idx)
            .cloned()
            .map(|sst| SsTableIterator::create_and_seek_to_key(sst, key))
            .transpose()?;
        let next_sst_idx = current_idx + 1;
        let mut iter = SstConcatIterator {
            current,
            next_sst_idx,
            sstables,
        };
        if !iter.is_valid() && iter.sstables.get(iter.next_sst_idx).is_some() {
            iter.next()?;
        }
        Ok(iter)
    }
}

impl StorageIterator for SstConcatIterator {
    type KeyType<'a> = KeySlice<'a>;

    fn key(&self) -> KeySlice<'_> {
        self.current
            .as_ref()
            .expect("key() called on invalid iterator")
            .key()
    }

    fn value(&self) -> &[u8] {
        self.current
            .as_ref()
            .expect("value() called on invalid iterator")
            .value()
    }

    fn is_valid(&self) -> bool {
        match self.current.as_ref() {
            Some(sst) => sst.is_valid(),
            None => false,
        }
    }

    fn next(&mut self) -> Result<()> {
        self.current
            .as_mut()
            .expect("next() called on invalid iterator")
            .next()?;
        if !self.is_valid()
            && let Some(sst) = self.sstables.get(self.next_sst_idx).cloned()
        {
            self.current = Some(SsTableIterator::create_and_seek_to_first(sst)?);
            self.next_sst_idx += 1;
        }
        Ok(())
    }

    fn num_active_iterators(&self) -> usize {
        1
    }
}
