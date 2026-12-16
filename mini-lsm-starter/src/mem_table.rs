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

use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use anyhow::Result;
use bytes::Bytes;
use crossbeam_skiplist::SkipMap;
use ouroboros::self_referencing;

use crate::iterators::StorageIterator;
use crate::key::{KeyBytes, KeySlice, TS_DEFAULT};
use crate::table::SsTableBuilder;
use crate::wal::Wal;

/// A basic mem-table based on crossbeam-skiplist.
///
/// An initial implementation of memtable is part of week 1, day 1. It will be incrementally implemented in other
/// chapters of week 1 and week 2.
pub struct MemTable {
    map: Arc<SkipMap<KeyBytes, Bytes>>,
    wal: Option<Wal>,
    id: usize,
    approximate_size: Arc<AtomicUsize>,
}

impl MemTable {
    /// Week 1 Day 1: create the plain in-memory memtable.
    pub fn create(id: usize) -> Self {
        MemTable {
            map: Arc::new(SkipMap::new()),
            wal: None,
            id,
            approximate_size: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Week 2 Day 6: create a memtable backed by a write-ahead log.
    pub fn create_with_wal(id: usize, path: impl AsRef<Path>) -> Result<Self> {
        Ok(MemTable {
            map: Arc::new(SkipMap::new()),
            wal: Some(Wal::create(path)?),
            id,
            approximate_size: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Week 2 Day 6: recover a memtable from its write-ahead log.
    pub fn recover_from_wal(id: usize, path: impl AsRef<Path>) -> Result<Self> {
        let map = SkipMap::new();
        let wal = Wal::recover(path, &map)?;
        let size = map
            .iter()
            .map(|entry| entry.key().raw_len() + entry.value().len())
            .sum();
        Ok(MemTable {
            map: Arc::new(map),
            wal: Some(wal),
            id,
            approximate_size: Arc::new(AtomicUsize::new(size)),
        })
    }

    pub fn for_testing_put_slice(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put(KeySlice::from_slice_with_ts(key, TS_DEFAULT), value)
    }

    pub fn for_testing_get_slice(&self, key: &[u8]) -> Option<Bytes> {
        self.get(KeySlice::from_slice_with_ts(key, TS_DEFAULT))
    }

    pub fn for_testing_scan_slice(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> MemTableIterator {
        // This function is only used in week 1 tests, so during the week 3 key-ts refactor, you do
        // not need to consider the bound exclude/include logic. Simply provide `DEFAULT_TS` as the
        // timestamp for the key-ts pair.
        self.scan(
            lower.map(|k| KeySlice::from_slice_with_ts(k, TS_DEFAULT)),
            upper.map(|k| KeySlice::from_slice_with_ts(k, TS_DEFAULT)),
        )
    }

    /// Week 1 Day 1: get a value by key.
    pub fn get(&self, key: KeySlice) -> Option<Bytes> {
        // SAFETY: `lookup` pretends `key`'s bytes are `'static` so we can probe the map without
        // copying. It is only borrowed by `SkipMap::get` for this call and dropped before `key`'s
        // borrow ends; it must never be cloned, returned, or inserted into the map.
        let lookup = KeyBytes::from_bytes_with_ts(
            Bytes::from_static(unsafe {
                std::mem::transmute::<&[u8], &'static [u8]>(key.key_ref())
            }),
            key.ts(),
        );
        self.map.get(&lookup).map(|e| e.value().clone())
    }

    /// Put a key-value pair into the memtable.
    ///
    /// Week 1 Day 1: put the key-value pair into the in-memory map.
    /// Week 2 Day 6: also append the data to the write-ahead log.
    /// Week 3 Day 5: route the write through the batch WAL implementation.
    pub fn put(&self, key: KeySlice, value: &[u8]) -> Result<()> {
        // Log first, so a write that fails to log is never visible in the memtable.
        if let Some(wal) = &self.wal {
            wal.put(key, value)?;
        }
        self.map.insert(
            KeyBytes::from_bytes_with_ts(Bytes::copy_from_slice(key.key_ref()), key.ts()),
            Bytes::copy_from_slice(value),
        );

        // Approximate: re-putting the same key@ts (e.g. twice in one batch) is not subtracted.
        let entry_size = key.raw_len() + value.len();
        self.approximate_size
            .fetch_add(entry_size, Ordering::Relaxed);
        Ok(())
    }

    /// Week 3 Day 5: put a batch of key-value pairs.
    pub fn put_batch(&self, data: &[(KeySlice, &[u8])]) -> Result<()> {
        unimplemented!()
    }

    pub fn sync_wal(&self) -> Result<()> {
        if let Some(ref wal) = self.wal {
            wal.sync()?;
        }
        Ok(())
    }

    /// Get an iterator over a range of keys.
    pub fn scan(&self, lower: Bound<KeySlice>, upper: Bound<KeySlice>) -> MemTableIterator {
        let to_key_bytes =
            |k: KeySlice| KeyBytes::from_bytes_with_ts(Bytes::copy_from_slice(k.key_ref()), k.ts());
        let bounds = (lower.map(to_key_bytes), upper.map(to_key_bytes));
        let mut iter = MemTableIterator::new(
            self.map.clone(),
            |map| map.range(bounds),
            (KeyBytes::new(), Bytes::new()),
        );
        iter.next().unwrap();
        iter
    }

    /// Flush the mem-table to SSTable. Implement in week 1 day 6.
    pub fn flush(&self, _builder: &mut SsTableBuilder) -> Result<()> {
        let mut iter = self.scan(Bound::Unbounded, Bound::Unbounded);
        while iter.is_valid() {
            _builder.add(iter.key(), iter.value());
            iter.next()?;
        }
        Ok(())
    }

    /// The largest timestamp of any version in this memtable, or 0 if it is empty.
    pub fn max_ts(&self) -> u64 {
        self.map.iter().map(|e| e.key().ts()).max().unwrap_or(0)
    }

    pub fn id(&self) -> usize {
        self.id
    }

    pub fn approximate_size(&self) -> usize {
        self.approximate_size
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Only use this function when closing the database
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

type SkipMapRangeIter<'a> = crossbeam_skiplist::map::Range<
    'a,
    KeyBytes,
    (Bound<KeyBytes>, Bound<KeyBytes>),
    KeyBytes,
    Bytes,
>;

/// An iterator over a range of `SkipMap`. This is a self-referential structure and please refer to week 1, day 2
/// chapter for more information.
///
/// This is part of week 1, day 2.
#[self_referencing]
pub struct MemTableIterator {
    /// Stores a reference to the skipmap.
    map: Arc<SkipMap<KeyBytes, Bytes>>,
    /// Stores a skipmap iterator that refers to the lifetime of `MemTableIterator` itself.
    #[borrows(map)]
    #[not_covariant]
    iter: SkipMapRangeIter<'this>,
    /// Stores the current key-value pair.
    item: (KeyBytes, Bytes),
}

impl StorageIterator for MemTableIterator {
    type KeyType<'a> = KeySlice<'a>;

    fn value(&self) -> &[u8] {
        let (_, value) = self.borrow_item();
        value
    }

    fn key(&self) -> KeySlice<'_> {
        let (key, _) = self.borrow_item();
        key.as_key_slice()
    }

    fn is_valid(&self) -> bool {
        !self.key().is_empty()
    }

    fn next(&mut self) -> Result<()> {
        let (key, value) = match self.with_iter_mut(|iter| iter.next()) {
            Some(entry) => (entry.key().clone(), entry.value().clone()),
            None => (KeyBytes::new(), Bytes::new()),
        };
        self.with_item_mut(|item| *item = (key, value));
        Ok(())
    }
}
